"""The engine without Spark: lifecycle, verdicts, retries, recovery, abort and cleanup."""

from __future__ import annotations

import threading
import time

import pytest

from wisen_sparkchaos import (
    CheckpointFault,
    DependencyFault,
    Experiment,
    Hypothesis,
    InterruptionFault,
    RecoveryObjectives,
    RestartPolicy,
    RetryPolicy,
    Schedule,
    ServiceFault,
    SteadyState,
    StorageFault,
    register_exception,
)
from wisen_sparkchaos.comparison import compare_experiments
from wisen_sparkchaos.exceptions import ChaosError, ConfigurationError, LifecycleError, UnsupportedError, is_simulated
from wisen_sparkchaos.models import Metric, Phase

EXACT = SteadyState(job_completes=True, output_equivalent=True)
RETRY = RetryPolicy(max_attempts=4, initial_delay=0.01)


def api_job(ctx):
    def pay():
        ctx.side_effect("order-1", "payments")
        return {"ok": True}

    return RETRY.run(lambda: ctx.call("api", pay), sleep=ctx.sleep)


def run(chaos, *args, **kw):
    return chaos.run(Experiment("e", *args, **kw), approved=True)


def rules(r):
    return {f.rule_id for f in r.findings}


@pytest.mark.parametrize("mode", ["unavailable", "timeout", "connection_reset", "rate_limited", "server_error"])
def test_transient_service_errors_are_absorbed(chaos, mode):
    r = run(chaos, api_job, ServiceFault(target="api", mode=mode, failures=2, latency_seconds=0.01), EXACT)
    r.assert_hypotheses_passed()
    assert r.metric("max_call_attempts") == 3
    assert r.metric("recovery_seconds") > 0
    assert "SVC001" in rules(r)
    assert [t.phase.value for t in r.transitions] == [
        "validating", "awaiting_approval", "baseline_measurement", "ready", "fault_injection", "observation", "recovery",
        "validation", "cleanup", "completed",
    ]  # fmt: skip


def test_response_lost_reveals_duplicate_side_effect(chaos):
    hyp = SteadyState(job_completes=True, max_duplicate_side_effects=0)
    r = run(chaos, api_job, ServiceFault(target="api", mode="response_lost"), hyp)
    assert r.verdict == "failed" and r.metric("duplicate_side_effects") == 1
    assert "IDM001" in rules(r) and "SVC001" not in rules(r)
    assert "idempotency" in r.resilience_categories


def test_malformed_empty_and_latency(chaos):
    r = run(chaos, api_job, ServiceFault(target="api", mode="malformed_response"), EXACT)
    assert r.verdict == "failed" and r.metric("output_equivalent") is False
    r = run(chaos, api_job, ServiceFault(target="api", mode="empty_response"), EXACT)
    assert r.verdict == "failed"
    r = run(chaos, api_job, ServiceFault(target="api", mode="latency", latency_seconds=0.2), EXACT)
    r.assert_hypotheses_passed()
    assert r.metric("runtime_seconds") >= 0.19


def test_retry_findings(chaos):
    hyp = SteadyState(job_completes=True)
    r = run(chaos, api_job, ServiceFault(target="api", mode="auth_failure", failures=1), hyp)
    assert "RTY002" in rules(r)
    r = run(chaos, api_job, ServiceFault(target="api", failures=50), hyp)
    assert {"RTY005", "REC001"} <= rules(r)
    r = run(chaos, lambda ctx: ctx.call("api", lambda: 1), ServiceFault(target="api"), hyp)
    assert "RTY001" in rules(r)

    def eager(ctx):
        while True:
            try:
                return ctx.call("api", lambda: 1)
            except ConnectionError:
                pass

    r = run(chaos, eager, ServiceFault(target="api", failures=20), hyp)
    assert {"RTY003", "RTY006"} <= rules(r)


def test_storage_faults_are_builtin_errors(chaos):
    seen = []

    def job(ctx):
        store = []
        for _ in range(2):
            try:
                ctx.call("out", store.append, 1, operation="write")
                break
            except OSError as exc:
                seen.append((type(exc).__mro__, getattr(exc, "errno", None), is_simulated(exc)))
        return store

    r = run(
        chaos,
        job,
        StorageFault(target="out", mode="interrupted_write"),
        SteadyState(output_equivalent=True, max_duplicate_rows=0),
    )
    assert r.verdict == "failed" and r.metric("duplicate_rows") == 1
    run(chaos, job, StorageFault(target="out", mode="disk_full"), EXACT).assert_hypotheses_passed()
    run(chaos, job, StorageFault(target="out", mode="permission_denied"), EXACT).assert_hypotheses_passed()
    assert seen[1][1] == 28 and PermissionError in seen[2][0] and all(s[2] for s in seen)


def test_dependency_and_custom_exception(chaos):
    def job(ctx):
        try:
            return ctx.require("json").dumps([1])
        except ImportError:
            return "[1]"

    run(chaos, job, DependencyFault(target="json"), EXACT).assert_hypotheses_passed()

    class DriverError(Exception):
        pass

    register_exception("driver-error", DriverError)

    def custom(ctx):
        try:
            return ctx.call("db", lambda: 1)
        except DriverError:
            return 1

    run(chaos, custom, ServiceFault(target="db", raises="driver-error"), EXACT).assert_hypotheses_passed()
    r = run(chaos, custom, ServiceFault(target="db", raises="unknown"), EXACT)
    assert r.phase == "failed" and "not registered" in r.reason and r.verdict == "inconclusive"


def test_skip_calls_and_schedule(chaos):
    def job(ctx):
        out = []
        for i in range(4):
            try:
                out.append(ctx.call("api", lambda i=i: i))
            except ConnectionError:
                out.append("x")
        return out

    r = run(chaos, job, ServiceFault(target="api", skip_calls=2), EXACT)
    assert [c.ok for c in r.calls] == [True, True, False, True]
    late = ServiceFault(target="api", schedule=Schedule(after_seconds=3000))
    assert run(chaos, job, late, EXACT).verdict == "inconclusive"

    def manual(ctx):
        first = ctx.call("api", lambda: 1)
        ctx.trigger("outage")
        try:
            return first + ctx.call("api", lambda: 1)
        except ConnectionError:
            return 2

    r = run(chaos, manual, ServiceFault(name="outage", target="api", schedule=Schedule(trigger="manual")), EXACT)
    r.assert_hypotheses_passed()
    assert [c.ok for c in r.calls] == [True, False]


def test_fault_expires(chaos):
    def job(ctx):
        for _ in range(100):
            try:
                return ctx.call("api", lambda: 1)
            except ConnectionError:
                ctx.sleep(0.02)

    r = run(chaos, job, ServiceFault(target="api", failures=10_000, duration_seconds=0.2), EXACT)
    r.assert_hypotheses_passed()
    assert 0.15 < r.metric("recovery_seconds") < 1.5


def test_restart_and_objectives(chaos):
    def job(ctx):
        ctx.boundary("mid")
        ctx.record_recovery_point(time.time() - 5)
        return [1, 2]

    r = run(chaos, job, InterruptionFault(target="mid"), SteadyState(recovers=True, output_equivalent=True))
    r.assert_hypotheses_passed()
    assert "REC002" in rules(r)
    ok = chaos.evaluate_recovery(r, RecoveryObjectives(rto_seconds=5, rpo_seconds=10, require_output_consistency=True))
    assert ok.compliant
    bad = chaos.evaluate_recovery(r.id, RecoveryObjectives(rpo_seconds=1))
    assert not bad.compliant and bad.objectives[0].outcome == "failed"


def test_rpo_without_evidence_is_inconclusive(chaos):
    r = run(chaos, lambda ctx: ctx.boundary("mid"), InterruptionFault(target="mid"), SteadyState(recovers=True))
    report = chaos.evaluate_recovery(r, RecoveryObjectives(rpo_seconds=100))
    assert report.objectives[0].outcome == "inconclusive" and not report.compliant


def test_lasting_outage_over_restarts(chaos):
    exp = dict(restart=RestartPolicy(max_restarts=3, withdraw_fault=False, delay_seconds=0.01))
    r = run(
        chaos, lambda ctx: ctx.call("api", lambda: 1), ServiceFault(target="api", failures=2), SteadyState(recovers=True), **exp
    )
    r.assert_hypotheses_passed()
    assert [x.completed for x in r.runs if x.role == "recovery"] == [False, True]


@pytest.mark.parametrize(
    ("mode", "state"), [("intact", "reused"), ("missing", "built"), ("truncated", "rebuilt"), ("incomplete", "rebuilt")]
)
def test_json_checkpoint(chaos, mode, state):
    def job(ctx):
        data = ctx.checkpoint("clean", lambda: list(range(50)))
        ctx.boundary("after")
        return sum(data)

    r = run(
        chaos,
        job,
        CheckpointFault(artifact="clean", boundary="after", mode=mode),
        SteadyState(recovers=True, output_equivalent=True),
    )
    r.assert_hypotheses_passed()
    assert r.checkpoints == {"clean": state}


def test_checkpoint_fault_breaks_naive_recovery(chaos):
    def job(ctx):
        path = ctx.artifacts / "naive.txt"
        if not path.exists():
            path.write_text("0123456789")
        ctx.boundary("after")
        return path.read_text()

    fault = CheckpointFault(artifact="naive.txt", boundary="after", mode="truncated")
    r = run(chaos, job, fault, SteadyState(recovers=True, output_equivalent=True))
    assert r.verdict == "failed" and r.metric("recovered") is True and r.metric("output_equivalent") is False
    gone = CheckpointFault(artifact="nothing", boundary="after")
    r = run(chaos, job, gone, SteadyState(recovers=True))
    assert r.phase == "failed" and "does not exist" in r.reason


def test_checks_custom_metrics_and_relative_hypotheses(chaos):
    def job(ctx):
        ctx.metric("rows", 10 if ctx.role == "baseline" else 7)
        try:
            ctx.call("api", lambda: 1)
        except ConnectionError:
            pass
        return [1]

    hyp = SteadyState(
        checks={"non-empty": lambda out: len(out) > 0, "broken": lambda out: out[5]},
        extra=(
            Hypothesis(metric="custom.rows", operator=">=", threshold=0.5, relative_to_baseline=True),
            Hypothesis(metric="custom.rows", operator=">=", threshold=0.9, relative_to_baseline=True, name="strict"),
            Hypothesis(metric="no.such", operator=">", threshold=1),
        ),
    )
    r = run(chaos, job, ServiceFault(target="api"), hyp)
    got = {h.name: h.outcome.value for h in r.hypotheses}
    assert got == {
        "check: non-empty": "passed", "check: broken": "inconclusive", "custom.rows": "passed", "strict": "failed", "no.such": "unsupported",
    }  # fmt: skip


def test_fails_with(chaos):
    def job(ctx):
        if ctx.call("api", lambda: "good") != "good":
            raise ValueError("schema check failed")

    r = run(chaos, job, ServiceFault(target="api", mode="malformed_response"), SteadyState(fails_with="schema check"))
    r.assert_hypotheses_passed()
    r = run(chaos, job, ServiceFault(target="api", mode="malformed_response"), SteadyState(fails_with="other"))
    assert r.verdict == "failed" and {"DAT007", "REC003"} <= rules(r)


def test_never_activated_is_not_a_pass(chaos):
    r = run(chaos, lambda ctx: 1, ServiceFault(target="api"), EXACT)
    assert r.verdict == "inconclusive" and "EXP001" in rules(r) and not r.passed


def test_baseline_failure_and_misuse(chaos):
    def broken(ctx):
        raise ValueError("password=hunter2 is wrong")

    r = run(chaos, broken, ServiceFault(target="api"), EXACT)
    assert r.phase == "failed" and r.verdict == "inconclusive"
    assert "hunter2" not in r.model_dump_json() and "***" in r.reason
    r = run(chaos, lambda a, b: 1, ServiceFault(target="api"), EXACT)
    assert "at most one" in r.reason
    r = run(chaos, lambda spark: 1, ServiceFault(target="api"), EXACT)
    assert "without a SparkSession" in r.reason


def test_nondeterministic_output(chaos):
    n = iter(range(100))

    def job(ctx):
        try:
            ctx.call("api", lambda: 1)
        except ConnectionError:
            pass
        return next(n)

    r = run(chaos, job, ServiceFault(target="api"), EXACT)
    assert r.verdict == "inconclusive" and "DAT004" in rules(r)
    r = run(chaos, job, ServiceFault(target="api"), EXACT, baseline_runs=1)
    assert any("one baseline run" in x for x in r.limitations)


# stopping -------------------------------------------------------------------------------------------------


def slow_job(ctx):
    for _ in range(200):
        ctx.sleep(0.05)


def test_timeout(chaos):
    r = run(chaos, slow_job, ServiceFault(target="api"), EXACT, timeout_seconds=0.4)
    assert (r.phase, r.verdict) == (Phase.ABORTED, "inconclusive") and "timeout" in r.reason
    assert {h.outcome.value for h in r.hypotheses} == {"not_evaluated"}
    r.assert_cleanup_complete()
    assert "EXP007" in rules(r)


@pytest.mark.parametrize("by_id", [True, False])
def test_abort_from_another_thread(chaos, by_id):
    ids: list[str] = []
    chaos.on_transition(lambda eid, phase, reason: ids.append(eid) if phase is Phase.BASELINE else None)

    def stop():
        while not ids:
            time.sleep(0.02)
        assert chaos.abort(ids[0] if by_id else None, "enough")

    t = threading.Thread(target=stop)
    t.start()
    r = run(chaos, slow_job, ServiceFault(target="api"), EXACT)
    t.join()
    assert r.phase == "aborted" and r.reason == "enough"
    assert chaos.abort(r.id) is False


def test_keyboard_interrupt_cleans_up_and_propagates(chaos):
    def job(ctx):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run(chaos, job, ServiceFault(target="api"), EXACT)
    row = chaos.store.history()[0]
    assert row["phase"] == "aborted" and list(chaos.store.runs.iterdir()) == []


def test_listener_errors_do_not_matter(chaos):
    def bad(*_):
        raise RuntimeError

    chaos.on_transition(bad)
    r = run(chaos, api_job, ServiceFault(target="api"), EXACT)
    r.assert_hypotheses_passed()
    assert any("listener" in x for x in r.limitations)


def test_lifecycle_rejects_illegal_steps(chaos):
    from wisen_sparkchaos.engine import Execution
    from wisen_sparkchaos.runtime import AbortSignal

    plan = chaos.plan(Experiment("e", api_job, ServiceFault(target="api")))
    chaos.store.begin("exp-x", "e", "t", [], None)
    ex = Execution(plan, None, store=chaos.store, spark=None, endpoints={}, signal=AbortSignal(), listeners=[], campaign_id=None, exp_id="exp-x", keep_artifacts=False)  # fmt: skip
    with pytest.raises(LifecycleError):
        ex.to(Phase.COMPLETED)


def test_experiment_validation():
    f = ServiceFault(target="api")
    for kw in (dict(name=""), dict(fault=[]), dict(fault=[f, f]), dict(baseline_runs=0), dict(materialize="x"), dict(timeout_seconds=0),
               dict(hypothesis=SteadyState())):  # fmt: skip
        with pytest.raises(ConfigurationError):
            Experiment(**{"name": "n", "workload": api_job, "fault": f, **kw})
    with pytest.raises(ConfigurationError, match="not registered"):
        Experiment("n", "missing-workload", f).resolve_workload()


def test_spark_methods_without_spark(chaos):
    r = run(chaos, lambda ctx: ctx.view("v", None), ServiceFault(target="api"), EXACT)
    assert UnsupportedError.__name__ in r.reason


# campaigns, tolerance, comparison ------------------------------------------------------------------------------


def test_campaign_score_risks_and_compare(chaos):
    ok = Experiment("ok", api_job, ServiceFault(target="api"), EXACT)
    bad = Experiment("dup", api_job, ServiceFault(target="api", mode="response_lost"), SteadyState(max_duplicate_side_effects=0))
    report = chaos.campaign("suite", [ok, bad]).run(approved=True)
    assert report.verdict == "failed" and len(report.results) == 2
    with pytest.raises(AssertionError, match="dup"):
        report.assert_hypotheses_passed()
    report.assert_cleanup_complete()
    s = chaos.resilience_score("suite")
    by = {c.category.value: c for c in s.categories}
    assert by["external_dependency"].score == pytest.approx(100 * 10 / 15, abs=0.1)
    assert by["network_dependency"].score == 100 and by["idempotency"].score == 0
    assert by["driver_recovery"].score is None and "driver_recovery" in s.untested
    assert s.overall <= 50 + 50 * s.coverage + 0.6
    risks = {r.id for r in chaos.risks(report.id)}
    assert "RISK-IDM001" in risks and "RISK-UNTESTED-driver_recovery" in risks

    a, b = report.results[0].id, chaos.run(ok, approved=True).id
    same = chaos.compare(a, b)
    assert same.comparable and not same.regressed
    other = chaos.compare(a, report.results[1].id)
    assert not other.comparable and any("mode" in d for d in other.material_differences)


def test_compare_ignores_ratio_noise_of_tiny_jobs(chaos):
    base = chaos.run(Experiment("ok", api_job, ServiceFault(target="api"), EXACT), approved=True)

    def timed(normal, faulty):
        times = {"baseline_runtime_seconds": normal, "runtime_seconds": faulty, "runtime_increase": faulty / normal - 1}
        return base.model_copy(update={"metrics": {**base.metrics, **{k: Metric(value=v) for k, v in times.items()}}})

    assert not compare_experiments(timed(0.001, 0.05), timed(0.001, 0.4)).regressions
    assert not compare_experiments(timed(0.001, 0.4), timed(0.001, 0.05)).improvements
    slower = compare_experiments(timed(10, 12), timed(10, 20))
    assert [r.subject for r in slower.regressions] == ["runtime_increase"]
    assert compare_experiments(timed(10, 20), timed(10, 12)).improvements


def test_regression_when_workload_gets_worse(chaos):
    state = {"attempts": 3}

    def job(ctx):
        return RetryPolicy(max_attempts=state["attempts"], initial_delay=0.01).run(lambda: ctx.call("api", lambda: 1))

    exp = Experiment("svc", job, ServiceFault(target="api"), EXACT)
    good = chaos.run(exp, approved=True)
    chaos.store.set_baseline("release-1", good.id)
    state["attempts"] = 1
    worse = chaos.run(exp, approved=True)
    report = chaos.compare("release-1", worse.id)
    assert report.comparable and report.regressed and report.regressions[0].severity == "critical"
    back = chaos.compare(worse.id, "release-1")
    assert back.improvements


def test_campaign_stops(chaos):
    bad = Experiment("bad", lambda ctx: ctx.call("api", lambda: 1), ServiceFault(target="api"), EXACT)
    report = chaos.campaign("c", [bad, bad.replace(name="second")], stop_on_critical_failure=True).run(approved=True)
    assert report.not_run == ["second"] and "critical" in report.stopped
    with pytest.raises(ConfigurationError):
        chaos.campaign("c", [])


def test_find_tolerance(chaos):
    exp = Experiment("svc", api_job, ServiceFault(target="api"), SteadyState(job_completes=True))
    t = chaos.find_tolerance(exp, "failures", 1, 9, approved=True)
    assert (t.survives, t.fails) == (3, 4)
    assert chaos.find_tolerance(exp, "failures", 1, 3, approved=True).fails is None
    assert chaos.find_tolerance(exp, "failures", 7, 9, approved=True).survives is None
    with pytest.raises(ConfigurationError):
        chaos.find_tolerance(exp, "nope", 1, 2, approved=True)


def test_check_idempotent_values(chaos):
    data = []
    assert chaos.check_idempotent(lambda: data.append(1), lambda: list(data)).equivalent is False


def test_one_slow_moment_is_not_a_backoff():
    from wisen_sparkchaos.retry import _backoff

    assert _backoff([0.0001, 0.05, 0.0001, 0.0002]) == "none"
    assert _backoff([0.1, 0.2, 0.4]) == "growing" and _backoff([0.1, 0.1, 0.1]) == "constant"
    assert _backoff([0.5, 0.1, 0.9]) == "irregular" and _backoff([]) == "not_applicable"


def test_retry_policy():
    calls = []

    def fn():
        calls.append(1)
        raise ConnectionError

    waits = []
    with pytest.raises(ConnectionError):
        RetryPolicy(max_attempts=3, initial_delay=1, jitter=0).run(fn, sleep=waits.append)
    assert len(calls) == 3 and waits == [1, 2]
    with pytest.raises(KeyError):
        RetryPolicy().run(lambda: {}["x"])


def test_chaos_error_is_not_simulated():
    assert not is_simulated(ChaosError("x")) and is_simulated("PythonException: [sparkchaos-simulated] boom")
