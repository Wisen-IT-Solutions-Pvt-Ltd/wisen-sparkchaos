"""CLI exit codes and the dashboard's access rules."""

from __future__ import annotations

import contextlib
import io
import json
import sys

import pytest
from typer.testing import CliRunner

from wisen_sparkchaos import __version__, cli, experiment

WORKLOADS = """
from wisen_sparkchaos import RetryPolicy, register_workload

@register_workload("good")
def good(ctx):
    return RetryPolicy(max_attempts=3, initial_delay=0.01).run(lambda: ctx.call("api", lambda: 1))

@register_workload("naive")
def naive(ctx):
    return ctx.call("api", lambda: 1)

@register_workload("idle")
def idle(ctx):
    return 1
"""


def definition(workload, fault="{type: service, target: api}", name=None):
    return (
        f"experiment: {{name: {name or workload}}}\nworkload: {{reference: {workload}}}\n"
        f"hypothesis: {{job_completes: true}}\nfault: {fault}\n"
    )


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    name = f"wl_{abs(hash(str(tmp_path)))}"
    (tmp_path / f"{name}.py").write_text(WORKLOADS)
    for w in ("good", "naive", "idle"):
        (tmp_path / f"{w}.yaml").write_text(definition(w))
    (tmp_path / "wide.yaml").write_text(definition("good", "{type: task_failure, partitions: [0,1,2,3,4,5,6]}"))
    (tmp_path / "cpu.yaml").write_text(definition("good", "{type: resource_pressure, resource: cpu}"))
    monkeypatch.setattr("wisen_sparkchaos.experiment._WORKLOADS", {})  # every call stands for a new process

    def call(*args, code=0):
        args = [name if a == "@W" else a for a in args]

        experiment._WORKLOADS.clear()
        sys.modules.pop(name, None)
        sys.modules.pop("chaos_workloads", None)
        out, errs = io.StringIO(), io.StringIO()
        monkeypatch.setattr(sys, "argv", ["sparkchaos", *args])
        monkeypatch.setattr(cli.err, "_file", errs, raising=False)
        got = 0
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(errs):
            try:
                cli.main()
            except SystemExit as exc:
                got = exc.code or 0
        assert got == code, (args, got, out.getvalue()[-1500:], errs.getvalue()[-1500:])
        return out.getvalue() + ("" if got in (0, 1) else errs.getvalue())

    return call


def plan(run, file, *extra):
    return json.loads(run("-f", "json", "experiments", "plan", file, "-w", "@W", *extra))["id"]


def test_plan_approve_run_flow(run):
    pid = plan(run, "good.yaml")
    assert "not approved" in run("experiments", "run", pid, "-w", "@W", code=3)
    run("--dry-run", "experiments", "run", pid, "-w", "@W", "--approve")
    data = json.loads(
        run("-f", "json", "experiments", "run", pid, "-w", "@W", "--approve", "--report", "r.xml", "--report", "r.html")
    )
    assert data["verdict"] == "passed"
    assert "already executed" in run("experiments", "run", pid, "-w", "@W", "--approve", code=2)
    eid = data["id"]
    for cmd in (["experiments", "status", eid], ["experiments", "show", eid], ["experiments", "history"], ["evidence", "list", eid],
                ["experiments", "annotate", eid, "--note", "n", "--tag", "t", "--baseline", "rel"], ["compare", "rel", eid],
                ["regression", "rel", eid], ["score"], ["risks"], ["experiments", "abort", eid], ["experiments", "cleanup"],
                ["recovery", "evaluate", eid, "--rto", "60"], ["report", "generate", eid], ["history", "export", "h.zip", eid],
                ["history", "backup", "b.db"], ["history", "audit"], ["history", "prune", "--keep-days", "1"],
                ["--store", "other", "history", "import", "h.zip"]):  # fmt: skip
        run(*cmd)
    run("recovery", "evaluate", eid, "--rpo", "60", code=4)
    run("recovery", "evaluate", eid, "--rto", "0.000001", code=1)
    run("recovery", "evaluate", eid, code=2)


def test_exit_codes(run):
    run("experiments", "run", plan(run, "naive.yaml"), "-w", "@W", "--approve", code=1)
    run("experiments", "run", plan(run, "idle.yaml"), "-w", "@W", "--approve", code=4)
    run("experiments", "plan", "wide.yaml", "-w", "@W", code=3)
    run("experiments", "plan", "good.yaml", "-w", "@W", "-e", "production", code=3)
    run("experiments", "plan", "missing.yaml", code=2)
    run("experiments", "plan", "good.yaml", "-w", "no_such_module", code=2)
    run("safety", "validate", "wide.yaml", code=3)
    run("safety", "validate", "good.yaml")
    run("--set", "safety.allow_production=true", "doctor", code=2)
    run("--format", "xml", "doctor", code=2)


def test_policy_change_invalidates_a_plan(run):
    pid = plan(run, "good.yaml")
    assert "changed since planning" in run(
        "--set", "safety.max_affected_partitions=2", "experiments", "run", pid, "-w", "@W", "--approve", code=2
    )


def test_real_resources_need_confirmation(run):
    s = ("--set", "safety.allow_environment_faults=true")
    pid = json.loads(run(*s, "-f", "json", "experiments", "plan", "cpu.yaml", "-w", "@W"))["id"]
    run(*s, "experiments", "run", pid, "-w", "@W", "--approve", code=3)
    pid = json.loads(run(*s, "-f", "json", "experiments", "plan", "cpu.yaml", "-w", "@W"))["id"]
    run(*s, "experiments", "run", pid, "-w", "@W", "--approve", "--confirm-environment", "local-test")


def test_init_and_campaign(run, tmp_path):
    run("init", "--ci", "github")
    (tmp_path / "chaos_workloads.py").write_text((tmp_path / "chaos_workloads.py").read_text() + "\n# mine\n")
    run("init")
    assert "# mine" in (tmp_path / "chaos_workloads.py").read_text()
    run("experiments", "validate", "chaos/price-api-outage.yaml")
    campaign = ("chaos/campaign.yaml", "-w", "chaos_workloads")
    run("campaigns", "plan", *campaign)
    run("campaigns", "run", *campaign, code=3)
    run("--dry-run", "campaigns", "run", *campaign)
    run("campaigns", "run", *campaign, "--approve", "--report", "c.xml")
    assert "ci-resilience" in run("campaigns", "list")


def test_catalog_commands(run):
    assert run("version").strip() == __version__
    for cmd in (["doctor"], ["scenarios", "list", "--category", "data"], ["scenarios", "describe", "task-transient-failure"],
                ["faults", "list"], ["faults", "describe", "service"], ["rules", "list"], ["safety", "show-policy"]):  # fmt: skip
        assert run(*cmd)
        assert json.loads(run("-f", "json", *cmd)) is not None
        assert run("-f", "yaml", *cmd) and run("-q", *cmd) == ""
    run("faults", "describe", "x", code=2)
    run("scenarios", "describe", "x", code=2)


def test_help():
    r = CliRunner().invoke(cli.app, ["--help"])
    assert r.exit_code == 0 and "experiments" in r.output


# dashboard --------------------------------------------------------------------------------------------------


@pytest.fixture
def client(chaos):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from wisen_sparkchaos import ChaosConfig, Experiment, ServiceFault
    from wisen_sparkchaos.dashboard import create_app

    r = chaos.run(Experiment("e", lambda ctx: ctx.call("api", lambda: 1), ServiceFault(target="api")), approved=True)
    config = ChaosConfig.from_dict({"store": str(chaos.store.root)})
    app = create_app(config, token="secret-token")
    c = TestClient(app, base_url="http://127.0.0.1:8765", raise_server_exceptions=False)
    c.exp_id, c.config = r.id, config
    return c


def test_dashboard_reads(client):
    page = client.get("/")
    assert page.status_code == 200 and "script-src 'self'" in page.headers["content-security-policy"]
    assert "<script>" not in page.text and " onclick=" not in page.text
    js = client.get("/app.js").text
    assert "innerHTML" not in js and "eval(" not in js
    assert client.get("/app.css").status_code == 200
    for path in (
        "overview",
        "experiments",
        f"experiments/{client.exp_id}",
        f"experiments/{client.exp_id}/evidence",
        "catalog",
        "safety",
    ):
        assert client.get(f"/api/{path}").status_code == 200, path
    assert client.get(f"/api/experiments/{client.exp_id}").json()["propagation"]["edges"]
    assert client.get("/api/experiments/unknown").status_code == 404
    assert client.get("/docs").status_code == client.get("/openapi.json").status_code == 404


def test_dashboard_access_rules(client):
    from fastapi.testclient import TestClient

    from wisen_sparkchaos.dashboard import create_app, serve
    from wisen_sparkchaos.exceptions import ConfigurationError

    auth = {"X-Sparkchaos-Token": "secret-token"}
    assert client.get("/api/overview", headers={"Host": "evil.example"}).status_code == 400
    url = f"/api/experiments/{client.exp_id}/abort"
    assert client.post(url).status_code == 401
    assert client.post(url, headers={"X-Sparkchaos-Token": "é".encode()}).status_code == 401
    assert client.post(url, headers=auth).json() == {"requested": False}
    ok = client.post("/api/check", headers=auth, json={"definition": definition("anything")})
    assert ok.status_code == 200 and ok.json()["safe"] is True
    assert client.post("/api/check", headers=auth, json={"definition": "a: &x 1\nb: *x"}).status_code == 400
    assert client.post("/api/check", headers=auth, json={"definition": 5}).status_code == 422
    assert not [r for r in client.app.routes if "run" in r.path or "execute" in r.path]

    remote = TestClient(
        create_app(client.config, token="t", hosts={"10.0.0.5"}, protect_reads=True), base_url="http://10.0.0.5:1"
    )
    assert remote.get("/api/overview").status_code == 401
    assert remote.get("/api/overview", headers={"X-Sparkchaos-Token": "t"}).status_code == 200
    for args in (dict(host="10.0.0.5"), dict(host="0.0.0.0", allow_remote=True)):
        with pytest.raises(ConfigurationError):
            serve(client.config, **args)
