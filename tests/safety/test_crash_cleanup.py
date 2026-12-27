"""What `cleanup` does with the journal of a controller that died, one test per kind of action."""

from __future__ import annotations

import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from wisen_sparkchaos import (
    ChaosConfig,
    Experiment,
    SafetyPolicy,
    ServiceFault,
    SparkChaos,
    SteadyState,
    StreamingChaos,
    load_ramp,
)
from wisen_sparkchaos.exceptions import ApprovalError, ConfigurationError, SafetyViolation, UnsupportedError
from wisen_sparkchaos.models import CleanupAction
from wisen_sparkchaos.runtime import AbortSignal, ExecutorController, FaultRuntime


def crash(chaos, kind, target, **detail):
    s = chaos.store
    s.begin("exp-dead", "dead", "t", [], None)
    s.save_action("exp-dead", CleanupAction(id="a1", kind=kind, target=target, detail=detail))
    s._db.execute("UPDATE experiments SET heartbeat = 1")
    return chaos.cleanup()


SLEEPER = "import time; time.sleep(60)"


@pytest.fixture
def sleeper():
    p = subprocess.Popen([sys.executable, "-c", SLEEPER])
    yield p
    p.kill()
    p.wait(10)


def test_leftover_process_is_stopped(chaos, sleeper):
    pytest.importorskip("psutil")
    assert crash(chaos, "stop_process", "x", pids=[sleeper.pid], script=SLEEPER, started=time.time()).complete
    assert sleeper.wait(10) is not None


@pytest.mark.parametrize(("script", "age"), [("some-other-script.py", 0), (SLEEPER, 3600), ("", 0), (None, 0)])
def test_reused_pid_is_never_killed(chaos, sleeper, script, age):
    """Same number, but a different program or a process that started long after ours."""
    pytest.importorskip("psutil")
    assert crash(chaos, "stop_process", "x", pids=[sleeper.pid], script=script, started=time.time() - age).complete
    assert sleeper.poll() is None


def test_no_or_dead_processes(chaos):
    assert crash(chaos, "stop_process", "x").complete


def test_unverifiable_processes_stay_open(chaos, monkeypatch):
    monkeypatch.setitem(sys.modules, "psutil", None)
    report = crash(chaos, "stop_process", "x", pids=[1], script="s", started=1.0)
    assert not report.complete and "psutil" in report.actions[0].error


def test_endpoint(chaos):
    report = crash(chaos, "withdraw_fault", "endpoint:db")
    assert not report.complete and "register endpoint" in report.actions[0].error
    state = {"clear": False}
    controller = SimpleNamespace(apply=print, clear=lambda: state.update(clear=True), is_clear=lambda: state["clear"])
    chaos.register_endpoint("db", controller)
    assert chaos.cleanup().complete and state["clear"]


def test_conf_needs_the_session_and_unknown_needs_a_person(chaos):
    report = crash(chaos, "restore_conf", "x", before={})
    assert not report.complete and "SparkSession" in report.actions[0].error
    chaos.resolve_cleanup("exp-dead", "the session was closed")
    chaos.store._db.execute("DELETE FROM experiments")
    chaos.store._db.execute("DELETE FROM actions")
    report = crash(chaos, "something_else", "x")
    assert not report.complete and "manual check" in report.actions[0].error


def test_checkpoints_end_with_the_session(chaos):
    assert crash(chaos, "release_checkpoint", "x").complete
    assert chaos.cleanup("exp-dead").complete


# executor controller against a stub of the JVM object -------------------------------------------------------------


class Jsc:
    def __init__(self, ids, replace=True):
        self.ids, self.replace, self.killed = list(ids), replace, []

    def getExecutorIds(self):
        ids = self.ids
        return SimpleNamespace(apply=lambda i: ids[i], size=lambda: len(ids))

    def killAndReplaceExecutor(self, victim):
        self.killed.append(victim)
        self.ids.remove(victim)
        if self.replace:
            self.ids.append(str(len(self.killed) + 10))
        return True


def controller(jsc, count=1, timeout=0.3):
    spark = SimpleNamespace(sparkContext=SimpleNamespace(_jsc=SimpleNamespace(sc=lambda: jsc)))
    return ExecutorController(spark, count, timeout)


def test_executor_controller():
    with pytest.raises(UnsupportedError, match="survive"):
        controller(Jsc(["0"])).start()
    c = controller(Jsc(["0", "1"]))
    assert c.start() == ["0"] and c.wait_replaced()
    lost = controller(Jsc(["0", "1"], replace=False))
    lost.start()
    assert lost.wait_replaced() is False


def test_missing_replacement_is_an_incomplete_cleanup(tmp_path):
    fault = SimpleNamespace(id="f", targets=lambda: ["executors"], type="executor_loss")
    rt = FaultRuntime(
        experiment_id="e", run_dir=tmp_path, spark=None, faults=[], signal=AbortSignal(), save_action=lambda a: None
    )
    assert rt.stop_controller(fault) is True
    rt.start_controller(fault, controller(Jsc(["0", "1"], replace=False)))
    assert rt.stop_controller(fault) is False


# load ramp and streaming guards -------------------------------------------------------------------------------------


def test_load_ramp_guards(chaos, tmp_path, capsys):
    def job(ctx):
        ctx.sleep(ctx.scale / 1000)

    for rows in ([], [2, 1], [0, 1]):
        with pytest.raises(ConfigurationError):
            load_ramp(chaos, job, rows, approved=True)
    with pytest.raises(ApprovalError):
        load_ramp(chaos, job, [1])
    small = SparkChaos(safety_policy=SafetyPolicy(max_dataset_rows=10), store=tmp_path / "x")
    with pytest.raises(SafetyViolation, match="max_dataset_rows"):
        load_ramp(small, job, [11], approved=True)
    prod = SparkChaos(environment="prod", store=tmp_path / "y")
    with pytest.raises(SafetyViolation):
        load_ramp(prod, job, [1], approved=True)
    report = load_ramp(chaos, job, [1, 700, 70_000], max_step_seconds=0.5, approved=True)
    assert report.largest_passing == 700 and len(report.steps) == 2 and "step over" in report.stopped
    cancelled = load_ramp(chaos, job, [1, 60_000], max_total_seconds=0.5, approved=True)
    assert cancelled.largest_passing == 1 and "aborted" in cancelled.stopped
    report.summary()
    assert capsys.readouterr().out
    assert list(chaos.store.runs.iterdir()) == []


def test_streaming_guards(chaos):
    s = StreamingChaos(chaos)
    with pytest.raises(ConfigurationError, match="unknown streaming scenario"):
        s.experiment(lambda d: d, "nope", [[{"a": 1}]], "a long")
    with pytest.raises(ConfigurationError, match="at least one batch"):
        s.experiment(lambda d: d, "query_restart", [], "a long")
    assert "checkpoint_loss" in s.scenarios()


# propagation ------------------------------------------------------------------------------------------------------------


def test_propagation_uses_recorded_links_only():
    from wisen_sparkchaos.propagation import graph_dict

    def run(role, **kw):
        base = dict(role=role, completed=True, error_injected=None, jobs=[])
        return SimpleNamespace(**{**base, **kw})

    stage = dict(stage=3, failed_tasks=1, attempts=1)
    other = dict(stage=4, failed_tasks=0, attempts=1)
    jobs = [dict(job=1, status="SUCCEEDED", stages=[stage, other])]
    event = dict(kind="activated", fault_id="f", target="tasks:orders", partition=0, stage=3)
    result = SimpleNamespace(
        runs=[run("baseline"), run("fault", jobs=jobs, completed=False, error_injected=True), run("recovery"), run("recovery")],
        events=[event, {**event, "kind": "recovered"}, dict(kind="note")],
        consistency=SimpleNamespace(equivalent=True),
    )
    g = graph_dict(result)
    status = {n["id"]: n["status"] for n in g["nodes"]}
    assert status["task:tasks:orders/partition-0"] == "recovered"
    assert (status["stage:3"], status["stage:4"], status["output"]) == ("affected", "unaffected", "equivalent")
    edges = {(e["from"], e["to"]) for e in g["edges"]}
    assert ("task:tasks:orders/partition-0", "stage:3") in edges and ("run:recovery-1", "output") in edges
    assert {e["basis"] for e in g["edges"]} == {"instrumented", "spark"}
    assert graph_dict(SimpleNamespace(runs=[], events=[], consistency=None)) == {"nodes": [], "edges": []}


# campaign files -----------------------------------------------------------------------------------------------------------


def test_policy_merge_with_config_and_campaign_guards(tmp_path):
    config = ChaosConfig.from_dict({"safety": {"max_affected_partitions": 2}, "store": str(tmp_path / "s")})
    chaos = SparkChaos(config=config, safety_policy=SafetyPolicy(max_affected_partitions=9))
    assert chaos.policy.max_affected_partitions == 2
    exp = Experiment("e", lambda ctx: 1, ServiceFault(target="a"), SteadyState(job_completes=True))
    with pytest.raises(ApprovalError):
        chaos.campaign("c", [exp]).run()
    bad = tmp_path / "c.yaml"
    bad.write_text("campaign: {name: c, experiments: ['../outside.yaml']}")
    with pytest.raises(ConfigurationError):
        chaos.load_campaign(bad)
