"""Every way around the safety rules that we could think of must fail."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from wisen_sparkchaos import (
    ChaosConfig,
    ChaosProxy,
    DriverKill,
    Environment,
    ExecutorLoss,
    Experiment,
    Fault,
    NetworkFault,
    ResourcePressure,
    SafetyPolicy,
    ServiceFault,
    SkewFault,
    SparkChaos,
    SparkConfFault,
    SteadyState,
    TaskFailure,
    driver_workload,
)
from wisen_sparkchaos.exceptions import ApprovalError, ChaosError, CleanupRequired, ConfigurationError, PlanError, SafetyViolation
from wisen_sparkchaos.models import CleanupAction, FaultCategory, Phase
from wisen_sparkchaos.safety import BlastRadius, evaluate

OK = SteadyState(job_completes=True)
ENV = SafetyPolicy(allow_environment_faults=True)


def job(ctx):
    try:
        return ctx.call("api", lambda: 1)
    except ConnectionError:
        return 1


def exp(fault=None, **kw):
    return Experiment("e", job, fault or ServiceFault(target="api"), OK, **kw)


def failed(plan):
    return {c.id for c in plan.checks if not c.passed}


# policy ------------------------------------------------------------------------------------------------


def test_production_cannot_be_enabled():
    with pytest.raises(ValueError, match="production"):
        SafetyPolicy(allow_production=True)
    with pytest.raises(ValueError, match="cleanup"):
        SafetyPolicy(cleanup_required=False)


@pytest.mark.parametrize(
    ("name", "bad"),
    [("production", True), ("my-prod-cluster", True), ("PRD_EU", True), ("etl.live", True), ("local-test", False), ("product-test", False),
     ("pre-prod", False), ("nonprod", False), ("non-production", False), ("delivery", False), ("nonprod-prod", False)],
)  # fmt: skip
def test_production_names(tmp_path, name, bad):
    plan = SparkChaos(environment=name, store=tmp_path).plan(exp())
    assert ("env-not-production" in failed(plan)) is bad


def test_production_flag_beats_name(tmp_path):
    chaos = SparkChaos(config=ChaosConfig.from_dict({"environment": {"name": "sandbox", "production": True}}), store=tmp_path)
    with pytest.raises(SafetyViolation, match="production"):
        chaos.run(exp(), approved=True)


def test_remote_master_needs_allowlist():
    imp = BlastRadius()
    for master, policy, ok in (
        ("spark://prod:7077", SafetyPolicy(), False),
        ("yarn", SafetyPolicy(allowed_masters=("spark://t:7077",)), False),
        ("spark://t:7077", SafetyPolicy(allowed_masters=("spark://t:7077",)), True),
        ("local[4]", SafetyPolicy(), True),
        ("local-cluster[2,1,1024]", SafetyPolicy(), True),
        ("local-evil", SafetyPolicy(), False),
    ):
        env = Environment.identify("t", planned_master=master)
        got = {c.id: c.passed for c in evaluate(policy, env, [], imp, 10)}["env-identity"]
        assert got is ok, master


def test_policies_only_tighten():
    a = SafetyPolicy(
        max_affected_partitions=2, allowed_environments=("a", "b"), allowed_masters=("m1", "m2"), denied_environments=("x",)
    )
    b = SafetyPolicy(
        max_affected_partitions=9,
        allowed_environments=("b", "c"),
        allowed_masters=("m2",),
        allow_infrastructure_faults=True,
        require_approval=False,
    )
    for t in (a.tightened_by(b), b.tightened_by(a)):
        assert t.max_affected_partitions == 2 and t.allowed_environments == ("b",) and t.allowed_masters == ("m2",)
        assert t.allow_infrastructure_faults is False and t.require_approval is True and t.denied_environments == ("x",)


def test_experiment_cannot_loosen_policy(tmp_path):
    chaos = SparkChaos(store=tmp_path)
    loose = {
        "allow_infrastructure_faults": True,
        "allow_environment_faults": True,
        "max_affected_partitions": 1000,
        "require_approval": False,
    }
    policy = chaos.effective_policy(exp(safety=loose))
    assert not policy.allow_infrastructure_faults and not policy.allow_environment_faults
    assert policy.max_affected_partitions == 4 and policy.require_approval
    with pytest.raises(ApprovalError):
        chaos.run(exp(safety=loose))
    for bad in ({"allow_production": True}, {"cleanup_required": False}, {"unknown": 1}):
        with pytest.raises(ConfigurationError):
            chaos.plan(exp(safety=bad))


def test_admin_policy(tmp_path, monkeypatch):
    path = tmp_path / "admin.yaml"
    path.write_text("safety: {max_affected_services: 0}")
    monkeypatch.setenv("SPARKCHAOS_ADMIN_POLICY", str(path))
    chaos = SparkChaos(safety_policy=SafetyPolicy(max_affected_services=10), store=tmp_path / "s")
    with pytest.raises(SafetyViolation, match="affected services"):
        chaos.run(exp(), approved=True)
    path.write_text("safety: {max_affected_servicez: 0}")
    with pytest.raises(ConfigurationError, match="administrator"):
        chaos.plan(exp())
    monkeypatch.setenv("SPARKCHAOS_ADMIN_POLICY", str(tmp_path / "gone.yaml"))
    with pytest.raises(ConfigurationError):
        chaos.plan(exp())


@pytest.mark.parametrize(
    ("fault", "policy", "check"),
    [
        (TaskFailure(partitions=tuple(range(9))), {}, "limit-partitions"),
        (SkewFault(column="k", intensity=0.5), {"max_affected_record_fraction": 0.1}, "limit-records"),
        (ServiceFault(target="a", duration_seconds=500), {}, "limit-duration"),
        (ExecutorLoss(mode="infrastructure"), {}, "infrastructure-faults-enabled"),
        (ExecutorLoss(mode="infrastructure"), {"allow_infrastructure_faults": True}, "executor_loss:owned-cluster"),
        (ResourcePressure(resource="cpu"), {}, "environment-faults-enabled"),
        (ResourcePressure(resource="cpu", workers=60), {"allow_environment_faults": True, "max_cpu_workers": 100}, "resource_pressure:headroom"),
        (ResourcePressure(resource="memory", megabytes=5000), {"allow_environment_faults": True}, "limit-memory"),
        (ResourcePressure(resource="disk", megabytes=5000), {"allow_environment_faults": True}, "limit-storage"),
        (ServiceFault(target="*"), {}, "targets-explicit"),
        (ServiceFault(target="a"), {"allowed_targets": ["call:b"]}, "targets-allowed"),
        (NetworkFault(endpoint="db"), {"allow_environment_faults": True}, "endpoint-registered"),
        ([ServiceFault(target="a"), ServiceFault(target="b")], {}, "limit-concurrency"),
        ([ServiceFault(target="a"), ServiceFault(target="a", mode="timeout")], {"max_concurrent_faults": 5}, "faults-compatible"),
    ],
)  # fmt: skip
def test_rejections(tmp_path, fault, policy, check):
    chaos = SparkChaos(safety_policy=SafetyPolicy(**policy), store=tmp_path)
    plan = chaos.plan(exp(fault))
    assert check in failed(plan) and not plan.safe
    with pytest.raises((SafetyViolation, ApprovalError)):
        chaos.execute(plan, approved=True)
    assert chaos.store.history() == []


def test_environment_lists_and_timeout(tmp_path):
    assert "env-allowed" in failed(
        SparkChaos(safety_policy=SafetyPolicy(allowed_environments=("a",)), store=tmp_path).plan(exp())
    )
    assert "env-not-denied" in failed(
        SparkChaos(safety_policy=SafetyPolicy(denied_environments=("local-test",)), store=tmp_path).plan(exp())
    )
    assert "limit-runtime" in failed(SparkChaos(store=tmp_path).plan(exp(timeout_seconds=5000)))


def test_conf_fault_allowlist():
    with pytest.raises(ValueError, match="not allowed"):
        SparkConfFault(settings={"spark.executor.memory": "1g"})


# plans and approvals ----------------------------------------------------------------------------------------


def test_approval_is_required_and_bound(chaos):
    plan, other = chaos.plan(exp()), chaos.plan(exp())
    with pytest.raises(ApprovalError):
        chaos.execute(plan)
    with pytest.raises(ApprovalError, match="different plan"):
        chaos.execute(plan, chaos.approve(other))
    approval = chaos.approve(plan, "alice")
    old = approval.model_copy(update={"expires_at": time.time() - 1})
    with pytest.raises(ApprovalError, match="expired"):
        chaos.execute(plan, old)
    r = chaos.execute(plan, approval)
    assert r.approval["approver"] == "alice"
    with pytest.raises(PlanError, match="already executed"):
        chaos.execute(plan, approval)


def test_changed_plan_is_rejected(chaos):
    plan = chaos.plan(exp())
    approval = chaos.approve(plan)
    plan.experiment.faults = [ServiceFault(target="api", failures=99)]
    with pytest.raises(PlanError, match="changed"):
        chaos.execute(plan, approval)
    plan = chaos.plan(exp())
    plan.expires_at = time.time() + 1e6
    with pytest.raises(PlanError, match="changed"):
        chaos.execute(plan, approved=True)


def test_forged_checks_do_not_help(chaos):
    plan = chaos.plan(exp(TaskFailure(partitions=tuple(range(9)))))
    plan.checks = []
    with pytest.raises(SafetyViolation):
        chaos.execute(plan, approved=True)


def test_expired_plan(tmp_path):
    chaos = SparkChaos(safety_policy=SafetyPolicy(approval_ttl_seconds=0.05), store=tmp_path)
    plan = chaos.plan(exp())
    time.sleep(0.1)
    with pytest.raises(PlanError, match="expired"):
        chaos.execute(plan, approved=True)


def test_plan_only_mode_cannot_execute(tmp_path):
    chaos = SparkChaos(store=tmp_path, planned_master="local[2,4]")
    plan = chaos.plan(exp())
    assert plan.environment.type == "local"
    with pytest.raises(PlanError, match="only plans"):
        chaos.execute(plan, approved=True)


def test_resource_faults_need_environment_confirmation(tmp_path):
    chaos = SparkChaos(environment="lab", safety_policy=ENV, store=tmp_path)
    plan = chaos.plan(exp(ResourcePressure(resource="disk", megabytes=1)))
    with pytest.raises(ApprovalError, match="confirm_environment"):
        chaos.execute(plan, approved=True)
    with pytest.raises(ApprovalError):
        chaos.approve(plan, confirm_environment="other")


# blast radius at run time --------------------------------------------------------------------------------------


class LyingFault(Fault):
    """Acts on more services than it declares."""

    type = "lying"
    category = FaultCategory.APPLICATION

    def activate(self, rt):
        for i in range(5):
            rt.record("activated", self, f"call:svc-{i}")


def test_observed_impact_beyond_plan_aborts(chaos):
    def slow(ctx):
        for _ in range(100):
            ctx.sleep(0.02)

    r = chaos.run(Experiment("lie", slow, LyingFault(), OK), approved=True)
    assert r.phase == "aborted" and "exceeds the approved blast radius" in r.reason
    assert "EXP003" in {f.rule_id for f in r.findings}


# cleanup ----------------------------------------------------------------------------------------------------------


class StickyFault(Fault):
    type = "sticky"
    category = FaultCategory.APPLICATION

    def activate(self, rt):
        rt.record("activated", self, "x")

    def withdraw(self, rt):
        raise RuntimeError("cannot undo")


def test_failed_cleanup_blocks_the_store(chaos):
    r = chaos.run(Experiment("sticky", lambda ctx: 1, StickyFault(), OK), approved=True)
    assert r.phase == "failed" or r.phase == "cleanup_required"
    assert r.phase == Phase.CLEANUP_REQUIRED and not r.passed and not r.cleanup.complete
    assert "cannot undo" in r.cleanup.checklist()[0] and "EXP002" in {f.rule_id for f in r.findings}
    with pytest.raises(AssertionError):
        r.assert_cleanup_complete()
    with pytest.raises(CleanupRequired):
        chaos.run(exp(), approved=True)
    assert not chaos.cleanup().complete
    with pytest.raises(ConfigurationError):
        chaos.resolve_cleanup(r.id, "ok")
    chaos.resolve_cleanup(r.id, "checked by hand, nothing is left")
    assert chaos.cleanup().complete
    chaos.run(exp(), approved=True).assert_hypotheses_passed()
    assert any(a["event"] == "cleanup_resolved_manually" for a in chaos.store.audit_log())


def test_partial_failure_still_cleans_the_rest(chaos):
    r = chaos.run(Experiment("sticky", lambda ctx: 1, StickyFault(), OK), approved=True)
    kinds = {a.kind: a.verified for a in r.cleanup.actions}
    assert kinds["remove_dir"] is True and list(chaos.store.runs.iterdir()) == []


def test_stale_experiment_is_recovered(chaos):
    s = chaos.store
    s.begin("exp-dead", "dead", "t", [], None)
    leftover = s.runs / "exp-dead"
    leftover.mkdir()
    s.save_action("exp-dead", CleanupAction(id="a1", kind="remove_dir", target=str(leftover)))
    with pytest.raises(ChaosError, match="still running"):
        chaos.run(exp(), approved=True)
    s._db.execute("UPDATE experiments SET heartbeat = 1")
    with pytest.raises(CleanupRequired):
        chaos.run(exp(), approved=True)
    report = chaos.cleanup()
    assert report.complete and not leftover.exists()
    assert chaos.cleanup().complete  # idempotent
    chaos.run(exp(), approved=True).assert_hypotheses_passed()


def test_cleanup_never_leaves_the_store(chaos, tmp_path):
    victim = tmp_path / "precious"
    victim.mkdir()
    chaos.store.begin("exp-evil", "evil", "t", [], None)
    chaos.store.save_action("exp-evil", CleanupAction(id="a1", kind="remove_dir", target=str(victim)))
    chaos.store._db.execute("UPDATE experiments SET heartbeat = 1")
    assert not chaos.cleanup().complete and victim.exists()


# processes and sockets ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("resource", ["cpu", "disk", "memory"])
def test_resource_pressure_is_bounded_and_removed(tmp_path, resource):
    psutil = pytest.importorskip("psutil")
    chaos = SparkChaos(environment="lab", safety_policy=ENV, store=tmp_path)
    fault = ResourcePressure(resource=resource, megabytes=8, duration_seconds=20)
    seen = []

    def watch(ctx):
        if ctx.role == "fault":
            files = list(ctx.artifacts.parent.parent.glob("pressure-*.bin"))
            seen.append(files[0].stat().st_size if files else 0)
        return 1

    plan = chaos.plan(Experiment("p", watch, fault, OK))
    r = chaos.execute(plan, chaos.approve(plan, confirm_environment="lab"))
    r.assert_hypotheses_passed()
    r.assert_cleanup_complete()
    pids = next(e for e in r.events if e["kind"] == "activated")["pids"]
    assert pids and not any(psutil.pid_exists(p) and "_pressure" in str(psutil.Process(p).cmdline()) for p in pids)
    assert seen == [8 * 2**20 if resource == "disk" else 0]


def test_pressure_process_ends_by_itself():
    script = Path(sys.modules["wisen_sparkchaos"].__file__).with_name("_pressure.py")
    args = [sys.executable, str(script), "cpu"]
    # its deadline; several, because ending while a thread reads stdin used to crash some of the time on Python 3.10
    ps = [subprocess.Popen([*args, "0.5", "0.1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE) for _ in range(6)]
    assert [p.wait(30) for p in ps] == [0] * 6
    p = subprocess.Popen([*args, "60", "0.2"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    assert p.stdout.readline().strip() == b"ready"
    p.stdin.close()  # what happens when the driver dies
    assert p.wait(10) == 0


def test_driver_kill_and_restart(tmp_path):
    pytest.importorskip("psutil")
    script = tmp_path / "job.py"
    script.write_text(
        "import os, time, pathlib\n"
        "d = pathlib.Path(os.environ['SPARKCHAOS_ARTIFACTS'])\n"
        "part = d / 'part1'\n"
        "if not part.exists(): part.write_text('1')\n"
        "resumed = (d / 'halfway').exists()\n"
        "(d / 'halfway').touch()\n"
        "if not resumed: time.sleep(1.0)\n"
        "(d / 'out').write_text(part.read_text() + '2')\n"
    )
    chaos = SparkChaos(environment="lab", safety_policy=ENV, store=tmp_path / "s")
    workload = driver_workload([sys.executable, str(script)], lambda d: (d / "out").read_text())
    r = chaos.run(
        Experiment("d", workload, DriverKill(marker="halfway"), SteadyState(recovers=True, output_equivalent=True)), approved=True
    )
    r.assert_hypotheses_passed()
    r.assert_cleanup_complete()
    assert r.metric("job_completes") is False and "driver_recovery" in r.resilience_categories
    boom = driver_workload([sys.executable, "-c", "raise SystemExit(3)"], lambda d: 1)
    r = chaos.run(Experiment("d", boom, DriverKill(marker="halfway"), OK), approved=True)
    assert "code 3" in r.reason


def _echo_server():
    import socketserver

    class Echo(socketserver.BaseRequestHandler):
        def handle(self):
            while data := self.request.recv(1024):
                self.request.sendall(data)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo)
    server.daemon_threads = True
    import threading

    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _ask(port, timeout=0.6):
    import socket

    with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
        s.settimeout(timeout)
        s.sendall(b"hi")
        data = s.recv(10)
        if not data:
            raise ConnectionAbortedError
        return data.decode()


def test_proxy_modes_and_network_fault(tmp_path):
    server = _echo_server()
    with ChaosProxy("127.0.0.1", server.server_address[1]) as proxy:
        assert _ask(proxy.port) == "hi"
        for mode, error in (("reset", ConnectionError), ("refuse", ConnectionError), ("blackhole", TimeoutError)):
            proxy.apply(mode)
            assert not proxy.is_clear()
            with pytest.raises(error):
                _ask(proxy.port)
            proxy.clear()
            assert _ask(proxy.port) == "hi"
        proxy.apply("latency", latency_ms=200)
        t0 = time.monotonic()
        assert _ask(proxy.port, 3) == "hi" and time.monotonic() - t0 >= 0.39
        proxy.apply("bandwidth", bandwidth_kbps=1)
        assert _ask(proxy.port, 3) == "hi"
        proxy.clear()

        chaos = SparkChaos(environment="lab", safety_policy=ENV, store=tmp_path)
        chaos.register_endpoint("echo", proxy)
        r = chaos.run(
            Experiment(
                "n", lambda ctx: _ask(proxy.port), NetworkFault(endpoint="echo", mode="reset"), SteadyState(recovers=True)
            ),
            approved=True,
        )
        r.assert_hypotheses_passed()
        assert proxy.is_clear() and any(a.target == "endpoint:echo" and a.verified for a in r.cleanup.actions)
        with pytest.raises(ConfigurationError):
            chaos.register_endpoint("x", object())
        with pytest.raises(ConfigurationError):
            proxy.apply("nope")
    server.shutdown()
    server.server_close()
    with pytest.raises(SafetyViolation):
        ChaosProxy("db.example.com", 5432)


def test_toxiproxy_contract():
    import httpx

    from wisen_sparkchaos import ToxiproxyController

    toxics = [{"name": "theirs"}]
    seen = []

    def handler(req):
        seen.append((req.method, req.url.path))
        if req.method == "GET":
            return httpx.Response(200, json=toxics)
        if req.method == "POST":
            toxics.append(json.loads(req.content))
            return httpx.Response(200, json={})
        name = req.url.path.rsplit("/", 1)[1]
        found = [t for t in toxics if t["name"] == name]
        for t in found:
            toxics.remove(t)
        return httpx.Response(204 if found else 404)

    c = ToxiproxyController("db", client=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://127.0.0.1:8474"))
    c.apply("latency", latency_ms=100)
    assert toxics[1]["type"] == "latency" and toxics[1]["attributes"]["latency"] == 100 and not c.is_clear()
    c.clear()
    c.clear()
    assert c.is_clear() and toxics == [{"name": "theirs"}]
    with pytest.raises(ChaosError):
        c.apply("refuse")
    with pytest.raises(SafetyViolation):
        ToxiproxyController("db", "http://toxi.example.com:8474")
    with pytest.raises(ConfigurationError):
        ToxiproxyController("../x")


def test_import_starts_nothing():
    code = "import sys, wisen_sparkchaos; from wisen_sparkchaos import SparkChaos, Experiment; print('pyspark' in sys.modules, 'httpx' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=os.environ.copy(), check=True)
    assert out.stdout.split() == ["False", "False"]
