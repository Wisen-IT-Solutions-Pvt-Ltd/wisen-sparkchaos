"""Command-line interface.

Exit codes: 0 passed, 1 a hypothesis failed or a regression was found, 2 invalid input, 3 rejected by safety or
approval, 4 inconclusive or aborted, 5 cleanup required.
"""

from __future__ import annotations

import importlib
import json
import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any

import typer
import yaml
from rich.console import Console
from rich.markup import escape

from ._version import __version__
from .exceptions import ApprovalError, ChaosError, CleanupRequired, ConfigurationError, PlanError, SafetyViolation
from .models import Phase, Verdict

app = typer.Typer(name="sparkchaos", help="Controlled fault injection and resilience testing for PySpark.", no_args_is_help=True)


def _group(name: str, text: str) -> typer.Typer:
    sub = typer.Typer(help=text, no_args_is_help=True)
    app.add_typer(sub, name=name)
    return sub


experiments = _group("experiments", "Validate, plan, run, stop and inspect experiments.")
campaigns = _group("campaigns", "Run several experiments in a row.")
scenarios_app = _group("scenarios", "Browse the scenario catalog.")
faults_app = _group("faults", "Browse the fault types.")
safety_app = _group("safety", "Inspect the safety policy.")
recovery_app = _group("recovery", "Evaluate recovery objectives.")
evidence_app = _group("evidence", "Search recorded evidence.")
rules_app = _group("rules", "Browse the diagnostic rules.")
report_app = _group("report", "Write reports.")
history_app = _group("history", "Export, import, back up and prune the history.")


class State:
    config: Any = None
    format: str = "human"
    quiet: bool = False
    dry_run: bool = False


state = State()
err = Console(stderr=True)


@app.callback()
def _main(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Configuration file (YAML or TOML).")] = None,
    profile: Annotated[str | None, typer.Option(help="Profile from the configuration file.")] = None,
    set_: Annotated[
        list[str] | None, typer.Option("--set", help="Override a setting, for example safety.max_memory_mb=64.")
    ] = None,
    store: Annotated[Path | None, typer.Option(help="History directory (default .sparkchaos).")] = None,
    format_: Annotated[str, typer.Option("--format", "-f", help="human, json or yaml.")] = "human",
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Print only errors; use the exit code.")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", "-v", help="Show debug logging.")] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Plan, but never execute.")] = False,
    plugins: Annotated[bool, typer.Option("--plugins", help="Load installed plugins (trusted code).")] = False,
) -> None:
    from .config import ChaosConfig, parse_override

    if format_ not in ("human", "json", "yaml"):
        raise ConfigurationError("--format must be human, json or yaml")
    logging.basicConfig(level=logging.DEBUG if verbose else logging.WARNING, stream=sys.stderr)
    overrides = dict(parse_override(s) for s in set_ or [])
    if store is not None:
        overrides["store"] = str(store)
    default = next((p for p in (Path("sparkchaos.yaml"), Path("sparkchaos.toml")) if p.is_file()), None)
    path = config or default
    state.config = ChaosConfig.load(path, profile, overrides) if path else ChaosConfig.from_dict({}, profile, overrides)
    state.format, state.quiet, state.dry_run = format_, quiet, dry_run
    if plugins:
        from .plugins import load_plugins

        for info in load_plugins():
            if info.error:
                err.print(f"[yellow]plugin {escape(info.group)}:{escape(info.name)} was skipped: {escape(info.error)}[/]")


def _emit(data: Any, human: Callable[[], None]) -> None:
    if state.quiet:
        return
    if state.format == "json":
        typer.echo(json.dumps(data, indent=2, default=str))
    elif state.format == "yaml":
        typer.echo(yaml.safe_dump(json.loads(json.dumps(data, default=str)), sort_keys=False, allow_unicode=True), nl=False)
    else:
        human()


def _table(title: str, columns: list[str], rows: list[list[Any]]) -> None:
    from .reporting.console import print_table

    print_table(title, columns, rows)


Workloads = Annotated[
    list[str] | None,
    typer.Option("--workloads", "-w", help="Python module that registers workloads. It is imported: trusted code only."),
]
Master = Annotated[
    str | None, typer.Option(help="Spark master of the test session, for example 'local[2,4]'. Without it no Spark is started.")
]
Conf = Annotated[list[str] | None, typer.Option("--conf", help="Spark setting key=value for the test session.")]
EnvName = Annotated[str | None, typer.Option("--environment", "-e", help="Environment name.")]
Approve = Annotated[bool, typer.Option("--approve", help="Approve this exact plan.")]
Confirm = Annotated[
    str | None, typer.Option("--confirm-environment", help="Repeat the environment name for faults that use real resources.")
]
Reports = Annotated[list[Path] | None, typer.Option("--report", help="Write a report; the format follows the extension.")]


def _import(modules: list[str] | None) -> None:
    if modules and str(Path.cwd()) not in sys.path:
        sys.path.insert(0, str(Path.cwd()))
    for name in modules or []:
        try:
            importlib.import_module(name)
        except ImportError as exc:
            raise ConfigurationError(f"cannot import workloads module {name!r}: {exc}") from exc


def _session(master: str, conf: list[str] | None) -> Any:
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise ConfigurationError('PySpark is not installed: pip install "wisen-sparkchaos[spark]"') from exc
    builder = SparkSession.builder.master(master).appName("sparkchaos").config("spark.ui.showConsoleProgress", "false")
    for item in conf or []:
        key, sep, value = item.partition("=")
        if not sep:
            raise ConfigurationError(f"--conf {item!r} must look like key=value")
        builder = builder.config(key, value)
    return builder.getOrCreate()


def _chaos(spark: Any = None, environment: str | None = None, planned_master: str | None = None) -> Any:
    from .chaos import SparkChaos

    return SparkChaos(spark, environment, config=state.config, planned_master=planned_master)


def _code(verdict: Verdict, phase: Phase) -> int:
    if phase is Phase.CLEANUP_REQUIRED:
        return 5
    return {Verdict.PASSED: 0, Verdict.FAILED: 1}.get(verdict, 4)


def _write_reports(target: Any, reports: list[Path] | None) -> None:
    for path in reports or []:
        out = target.export(path)
        if not state.quiet:
            err.print(f"report: {escape(str(out))}")


# general ------------------------------------------------------------------------------------------------


@app.command()
def version() -> None:
    """Print the version."""
    typer.echo(__version__)


@app.command()
def doctor() -> None:
    """Check what works in this environment. Changes nothing outside the history directory."""
    import os
    import shutil
    from importlib.metadata import PackageNotFoundError
    from importlib.metadata import version as dist

    rows: list[list[Any]] = [["python", "ok", sys.version.split()[0]]]
    for package, extra, purpose in (
        ("pyspark", "spark", "Spark workloads"),
        ("pyarrow", "arrow", "exact pass-through of rows in task faults"),
        ("psutil", "pressure", "memory pressure and driver kill"),
        ("fastapi", "dashboard", "the dashboard"),
        ("prometheus-client", "observability", "Prometheus metrics"),
    ):
        try:
            rows.append([package, "ok", dist(package)])
        except PackageNotFoundError:
            rows.append([package, "missing", f"needed for {purpose}: wisen-sparkchaos[{extra}]"])
    java = os.environ.get("JAVA_HOME") or shutil.which("java")
    rows.append(["java", "ok" if java else "missing", java or "needed to start Spark; planning works without it"])
    chaos = _chaos()
    rows.append(["history", "ok", str(chaos.store.root)])
    open_ids = [r["id"] for r in chaos.store.history(limit=1000) if r["phase"] == "cleanup_required"]
    rows.append(["cleanup", "open" if open_ids else "ok", ", ".join(open_ids) or "nothing open"])
    admin = os.environ.get("SPARKCHAOS_ADMIN_POLICY")
    if admin:
        from .safety import admin_policy

        admin_policy()
    rows.append(["administrator policy", "ok", admin or "not set (SPARKCHAOS_ADMIN_POLICY)"])
    _emit(
        [dict(zip(("check", "status", "detail"), r, strict=True)) for r in rows],
        lambda: _table("Environment", ["check", "status", "detail"], rows),
    )


_CONFIG = """# wisen-sparkchaos configuration. Experiment files can lower these limits but never raise them.
environment:
  name: local-test
store: .sparkchaos
safety:
  max_duration_seconds: 120
  max_affected_partitions: 4
recovery:
  rto_seconds: 120
"""
_WORKLOAD = '''"""Workloads that experiment files refer to by name."""

from wisen_sparkchaos import RetryPolicy, register_workload


@register_workload("orders_total")
def orders_total(ctx):
    """Reads prices from a service that may fail, then adds them up."""

    def fetch():
        return [{"id": 1, "price": 10.0}, {"id": 2, "price": 5.5}]

    policy = RetryPolicy(max_attempts=3, initial_delay=0.05)
    rows = policy.run(lambda: ctx.call("price-api", fetch), sleep=ctx.sleep)
    return sum(r["price"] for r in rows)
'''
_EXPERIMENT = """experiment:
  name: price-api-outage
  description: The price service refuses the first connection.
workload:
  reference: orders_total
hypothesis:
  job_completes: true
  output_equivalent: true
  max_call_attempts: 3
fault:
  type: service
  target: price-api
  mode: unavailable
"""
_CAMPAIGN = """campaign:
  name: ci-resilience
  experiments:
    - price-api-outage.yaml
"""


@app.command()
def init(
    directory: Annotated[Path, typer.Argument(help="Target directory.")] = Path("."),
    ci: Annotated[str | None, typer.Option(help="Also write a CI file: github, gitlab, jenkins or azure.")] = None,
) -> None:
    """Create a small working project. Existing files are never overwritten."""
    files = {
        "sparkchaos.yaml": _CONFIG,
        "chaos_workloads.py": _WORKLOAD,
        "chaos/price-api-outage.yaml": _EXPERIMENT,
        "chaos/campaign.yaml": _CAMPAIGN,
    }
    if ci:
        from .cicd import ci_template

        name, text = ci_template(ci)
        files[name] = text
    done = []
    for name, text in files.items():
        path = directory / name
        if path.exists():
            done.append([name, "kept"])
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
        done.append([name, "created"])

    def human() -> None:
        _table("Project files", ["file", "status"], done)
        typer.echo("Next: sparkchaos campaigns run chaos/campaign.yaml --workloads chaos_workloads --approve")

    _emit(dict(done), human)


@app.command()
def dashboard(
    host: Annotated[str, typer.Option(help="Address to bind.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="Port to bind.")] = 8765,
    allow_remote: Annotated[bool, typer.Option(help="Permit a non-loopback address. All requests then need the token.")] = False,
) -> None:
    """Start the local web dashboard. It can stop experiments but not start them."""
    from .dashboard import serve

    serve(state.config, host=host, port=port, allow_remote=allow_remote)


@app.command()
def compare(
    baseline: str, candidate: str,
    fail_on_regression: Annotated[bool, typer.Option(help="Exit with code 1 when something regressed.")] = False,
) -> None:  # fmt: skip
    """Compare two recorded experiments (identifier, unique prefix, name or baseline name)."""
    report = _chaos().compare(baseline, candidate)
    _emit(report.model_dump(mode="json"), report.show_regressions)
    if fail_on_regression and report.regressed:
        raise typer.Exit(1)


@app.command()
def regression(baseline: str, candidate: str) -> None:
    """Like ``compare --fail-on-regression``, for CI."""
    compare(baseline, candidate, fail_on_regression=True)


@app.command()
def score(
    campaign: Annotated[str | None, typer.Argument(help="Campaign name or identifier. Default: whole history.")] = None,
) -> None:
    """Show the resilience score and the untested categories."""
    result = _chaos().resilience_score(campaign)
    _emit(result.model_dump(mode="json"), result.summary)


@app.command()
def risks(campaign: Annotated[str | None, typer.Argument(help="Campaign name or identifier.")] = None) -> None:
    """List reliability risks, including categories that were never tested."""
    found = _chaos().risks(campaign)
    rows = [[r.severity, r.id, r.description, r.mitigation] for r in found]
    _emit([r.model_dump(mode="json") for r in found], lambda: _table("Risks", ["severity", "id", "risk", "mitigation"], rows))


# experiments ---------------------------------------------------------------------------------------------


@experiments.command("validate")
def experiments_validate(file: Path) -> None:
    """Check a definition without Spark and without the workload."""
    from .experiment import load_experiment

    loaded = load_experiment(file)
    data = loaded.experiment.definition()
    _emit(data, lambda: typer.echo(f"{file}: valid ({', '.join(f['type'] for f in data['faults'])})"))


@experiments.command("plan")
def experiments_plan(file: Path, workloads: Workloads = None, master: Master = None, environment: EnvName = None) -> None:
    """Compute targets, blast radius and safety checks, and store the plan. Starts nothing."""
    from .experiment import load_experiment

    _import(workloads)
    loaded = load_experiment(file)
    loaded.experiment.resolve_workload()
    plan = _chaos(None, environment or loaded.environment, master).plan(loaded.experiment)
    _emit(plan.to_dict(), plan.preview)
    if not plan.safe:
        raise typer.Exit(3)


@experiments.command("run")
def experiments_run(
    plan_id: str, workloads: Workloads = None, conf: Conf = None, approve: Approve = False, confirm_environment: Confirm = None,
    report: Reports = None,
) -> None:  # fmt: skip
    """Execute a stored plan once. The workload, policy and limits must be exactly the planned ones."""
    from .experiment import Experiment

    _import(workloads)
    stored = _chaos().store.plan(plan_id)
    if stored["used"]:
        raise PlanError(f"plan {plan_id} was already executed; create a new plan")
    import time

    if time.time() > stored["expires"]:
        raise PlanError(f"plan {plan_id} has expired; create a new plan")
    data = stored["data"]
    if not approve and data["policy"]["require_approval"]:
        raise ApprovalError("the plan is not approved; check it and add --approve")
    if state.dry_run:
        _emit(data, lambda: typer.echo(f"dry run: {plan_id} was not executed"))
        return
    exp = Experiment.from_definition(data["definition"])
    env = data["environment"]
    spark = _session(env["master"], conf) if env["master"] else None
    try:
        chaos = _chaos(spark, env["name"])
        plan = chaos.plan(exp)
        if plan.scope_fingerprint != data["scope_fingerprint"]:
            raise PlanError("the workload, policy, limits or environment changed since planning; create a new plan")
        chaos.store.use_plan(plan_id)
        approval = chaos.approve(plan, confirm_environment=confirm_environment) if approve else False
        result = chaos.execute(plan, approved=approval)
    finally:
        if spark is not None:
            spark.stop()
    _write_reports(result, report)
    _emit(result.model_dump(mode="json"), result.summary)
    raise typer.Exit(_code(result.verdict, result.phase))


@experiments.command("status")
def experiments_status(experiment_id: str) -> None:
    """Show the lifecycle of an experiment, also while it runs."""
    data = _chaos().store.status(experiment_id)

    def human() -> None:
        _table(
            f"{data['id']} ({data['phase']})",
            ["time", "phase", "reason"],
            [[t["at"], t["phase"], t["reason"]] for t in data["transitions"]],
        )
        for item in data["open_cleanup"]:
            typer.echo(f"open cleanup: {item}")

    _emit(data, human)


@experiments.command("show")
def experiments_show(experiment_id: str) -> None:
    """Show the full result of a finished experiment."""
    result = _chaos().result(experiment_id)
    _emit(result.model_dump(mode="json"), result.summary)


@experiments.command("abort")
def experiments_abort(
    experiment_id: str, reason: Annotated[str, typer.Option(help="Recorded in the result.")] = "stopped from the CLI"
) -> None:
    """Ask a running experiment to stop. It withdraws its faults and cleans up."""
    delivered = _chaos().store.request_abort(experiment_id, reason)
    _emit({"requested": delivered}, lambda: typer.echo("abort requested" if delivered else "the experiment has already ended"))


@experiments.command("cleanup")
def experiments_cleanup(
    experiment_id: Annotated[str | None, typer.Argument(help="Default: all with open cleanup.")] = None,
    resolved: Annotated[
        str | None, typer.Option(help="Confirm that you completed the open actions by hand, and say how.")
    ] = None,
) -> None:
    """Finish the cleanup of interrupted experiments."""
    chaos = _chaos()
    if resolved is not None:
        if experiment_id is None:
            raise ConfigurationError("--resolved needs an experiment identifier")
        chaos.resolve_cleanup(experiment_id, resolved)
    report = chaos.cleanup(experiment_id)

    def human() -> None:
        typer.echo(f"cleanup {'complete' if report.complete else 'INCOMPLETE'}: {len(report.actions)} action(s)")
        for item in report.checklist():
            typer.echo(f"  open: {item}")

    _emit(report.model_dump(mode="json"), human)
    if not report.complete:
        raise typer.Exit(5)


@experiments.command("history")
def experiments_history(
    text: Annotated[str | None, typer.Option(help="Search in names, notes and results.")] = None,
    verdict: Annotated[str | None, typer.Option(help="passed, failed or inconclusive.")] = None,
    tag: Annotated[str | None, typer.Option()] = None,
    limit: Annotated[int, typer.Option(min=1, max=1000)] = 20,
    offset: Annotated[int, typer.Option(min=0)] = 0,
) -> None:
    """List recorded experiments, newest first."""
    rows = _chaos().store.history(text=text, verdict=verdict, tag=tag, limit=limit, offset=offset)
    table = [[r["id"], r["name"], r["verdict"] or "-", r["phase"], ", ".join(r["tags"])] for r in rows]
    _emit(rows, lambda: _table("Experiments", ["id", "name", "verdict", "phase", "tags"], table))


@experiments.command("annotate")
def experiments_annotate(
    experiment_id: str, note: Annotated[str | None, typer.Option()] = None, tag: Annotated[list[str] | None, typer.Option()] = None,
    baseline: Annotated[str | None, typer.Option(help="Register as the baseline with this name.")] = None,
) -> None:  # fmt: skip
    """Add a note or tags, or name the experiment as a baseline."""
    store = _chaos().store
    store.annotate(experiment_id, note, tag)
    if baseline:
        store.set_baseline(baseline, experiment_id)


# campaigns -------------------------------------------------------------------------------------------------


@campaigns.command("plan")
def campaigns_plan(file: Path, workloads: Workloads = None, master: Master = None, environment: EnvName = None) -> None:
    """Plan every experiment of a campaign file without running any."""
    _import(workloads)
    plans = _chaos(None, environment, master).load_campaign(file).plan()
    rows = [
        [
            p.experiment.name,
            "passed" if p.safe else "failed",
            ", ".join(p.targets),
            "; ".join(c.id for c in p.checks if not c.passed),
        ]
        for p in plans
    ]
    _emit([p.to_dict() for p in plans], lambda: _table("Campaign plan", ["experiment", "safety", "targets", "rejected by"], rows))
    if not all(p.safe for p in plans):
        raise typer.Exit(3)


@campaigns.command("run")
def campaigns_run(
    file: Path, workloads: Workloads = None, master: Master = None, conf: Conf = None, environment: EnvName = None,
    approve: Approve = False, report: Reports = None,
) -> None:  # fmt: skip
    """Plan and run a campaign file. Faults that use real resources cannot be approved here."""
    _import(workloads)
    if state.dry_run:
        campaigns_plan(file, None, master, environment)
        return
    if not approve and state.config.safety.require_approval:
        raise ApprovalError("the campaign is not approved; check `campaigns plan` and add --approve")
    spark = _session(master, conf) if master else None
    try:
        result = _chaos(spark, environment).load_campaign(file).run(approved=approve)
    finally:
        if spark is not None:
            spark.stop()
    _write_reports(result, report)
    _emit(result.model_dump(mode="json"), result.summary)
    codes = [_code(r.verdict, r.phase) for r in result.results]
    raise typer.Exit(5 if 5 in codes else 1 if 1 in codes else 4 if 4 in codes or result.not_run else 0)


@campaigns.command("list")
def campaigns_list() -> None:
    """List recorded campaigns."""
    rows = _chaos().store.campaigns()
    _emit(rows, lambda: _table("Campaigns", ["id", "name", "created"], [[r["id"], r["name"], r["created_at"]] for r in rows]))


# catalogs ------------------------------------------------------------------------------------------------------


@scenarios_app.command("list")
def scenarios_list(
    category: Annotated[str | None, typer.Option(help="compute, resource, data, dependency, streaming or recovery.")] = None,
) -> None:
    """List the scenario templates."""
    from .scenarios import catalog

    found = [s for s in catalog().values() if category in (None, s.category)]
    _emit(
        [s.model_dump() for s in found],
        lambda: _table(f"{len(found)} scenarios", ["id", "category", "title"], [[s.id, s.category, s.title] for s in found]),
    )


@scenarios_app.command("describe")
def scenarios_describe(name: str) -> None:
    """Show one scenario: purpose, instrumentation, fault, hypothesis, cleanup and limitations."""
    from .scenarios import scenario

    s = scenario(name)
    data = {**s.model_dump(), "mechanism": s.mechanism, "cleanup": s.cleanup}
    _emit(
        data,
        lambda: _table(
            s.title, ["field", "value"], [[k, json.dumps(v) if isinstance(v, (dict, list)) else v] for k, v in data.items()]
        ),
    )


@faults_app.command("list")
def faults_list() -> None:
    """List the fault types with category and mechanism."""
    from .faults import fault_types

    found = [cls.describe() for cls in fault_types().values()]
    rows = [[d.type, d.category, d.mechanism] for d in found]
    _emit(
        [d.model_dump(mode="json") for d in found],
        lambda: _table(f"{len(found)} fault types", ["type", "category", "mechanism"], rows),
    )


@faults_app.command("describe")
def faults_describe(name: str) -> None:
    """Show parameters, fidelity, side effects and limitations of one fault type."""
    from .faults import fault_types

    if name not in fault_types():
        raise ConfigurationError(f"unknown fault type {name!r}; run `sparkchaos faults list`")
    d = fault_types()[name].describe().model_dump(mode="json")
    params = d.pop("parameters")

    def human() -> None:
        _table(name, ["field", "value"], [[k, "; ".join(v) if isinstance(v, list) else str(v)] for k, v in d.items()])
        _table("Parameters", ["name", "schema"], [[k, json.dumps(v)] for k, v in params.items()])

    _emit({**d, "parameters": params}, human)


@rules_app.command("list")
def rules_list() -> None:
    """List the diagnostic rules."""
    from .rules import all_rules

    rows = [[r.id, r.severity, r.name, r.remediation] for r in all_rules()]
    data = [
        {
            "id": r.id,
            "name": r.name,
            "severity": r.severity.value,
            "impact": r.impact,
            "remediation": r.remediation,
            "needs": r.needs,
        }
        for r in all_rules()
    ]
    _emit(data, lambda: _table(f"{len(rows)} rules", ["id", "severity", "name", "remediation"], rows))


# safety, recovery, evidence, reports, history ----------------------------------------------------------------------


@safety_app.command("show-policy")
def safety_show() -> None:
    """Show the effective policy: configuration tightened by the administrator policy."""
    from .safety import admin_policy

    data = state.config.safety.tightened_by(admin_policy()).model_dump(mode="json")
    _emit(data, lambda: _table("Safety policy", ["setting", "value"], [[k, json.dumps(v)] for k, v in data.items()]))


@safety_app.command("validate")
def safety_validate(file: Path, master: Master = None, environment: EnvName = None) -> None:
    """Run the safety checks for a definition. Neither Spark nor the workload is needed."""
    from .experiment import load_experiment

    loaded = load_experiment(file)
    plan = _chaos(None, environment or loaded.environment, master).plan(loaded.experiment, save=False)
    data = {"safe": plan.safe, "checks": [c.model_dump() for c in plan.checks], "blast_radius": plan.impact.model_dump()}

    def human() -> None:
        plan.show_safety_checks()
        plan.show_blast_radius()

    _emit(data, human)
    if not plan.safe:
        raise typer.Exit(3)


@recovery_app.command("evaluate")
def recovery_evaluate(
    experiment_id: str, rto: Annotated[float | None, typer.Option(help="Seconds; default from the configuration.")] = None,
    rpo: Annotated[float | None, typer.Option(help="Seconds; default from the configuration.")] = None,
    consistency: Annotated[bool, typer.Option(help="Also require an equivalent output.")] = False,
) -> None:  # fmt: skip
    """Check RTO and RPO against recorded evidence."""
    from .recovery import RecoveryObjectives

    settings = state.config.recovery
    objectives = RecoveryObjectives(
        rto_seconds=rto if rto is not None else settings.rto_seconds,
        rpo_seconds=rpo if rpo is not None else settings.rpo_seconds,
        require_output_consistency=consistency,
    )
    report = _chaos().evaluate_recovery(experiment_id, objectives)
    if not report.objectives:
        raise ConfigurationError("give --rto, --rpo or --consistency, or set them in the configuration")
    _emit(report.model_dump(mode="json"), report.summary)
    if not report.compliant:
        raise typer.Exit(1 if any(o.outcome.value == "failed" for o in report.objectives) else 4)


@evidence_app.command("list")
def evidence_list(
    experiment_id: str,
    text: Annotated[str, typer.Option(help="Search text.")] = "",
    limit: Annotated[int, typer.Option(min=1)] = 100,
) -> None:
    """List evidence records of an experiment."""
    found = _chaos().store.evidence(experiment_id, text, limit)
    rows = [[e.id, e.source_type, e.source, e.summary] for e in found]
    _emit([e.model_dump(mode="json") for e in found], lambda: _table("Evidence", ["id", "type", "source", "summary"], rows))


@report_app.command("generate")
def report_generate(
    experiment_id: str,
    output: Annotated[list[Path] | None, typer.Option("--output", "-o", help="File; the format follows the extension.")] = None,
) -> None:
    """Write reports. Without --output, the formats and directory of the configuration are used."""
    from .reporting import FORMATS

    result = _chaos().result(experiment_id)
    settings = state.config.reporting
    unknown = [f for f in settings.formats if f not in FORMATS]
    if unknown:
        raise ConfigurationError(f"unknown report formats: {', '.join(unknown)}")
    paths = output or [Path(settings.directory) / f"{result.id}{FORMATS[f]}" for f in settings.formats]
    written = [str(result.export(p)) for p in paths]
    _emit(written, lambda: typer.echo("\n".join(written)))


@history_app.command("export")
def history_export(file: Path, experiment_ids: list[str]) -> None:
    """Write experiments and their evidence to a zip file with checksums."""
    typer.echo(str(_chaos().store.export(file, experiment_ids)))


@history_app.command("import")
def history_import(file: Path) -> None:
    """Import an export for comparison. Imported data is never executed."""
    ids = _chaos().store.import_bundle(file)
    _emit(ids, lambda: typer.echo("\n".join(ids)))


@history_app.command("backup")
def history_backup(file: Path) -> None:
    """Copy the history database, also while it is in use."""
    typer.echo(str(_chaos().store.backup(file)))


@history_app.command("prune")
def history_prune(keep_days: Annotated[float, typer.Option(min=0, help="Delete finished experiments older than this.")]) -> None:
    """Delete old experiments. Baselines and experiments with open cleanup are kept."""
    if state.dry_run:
        typer.echo("dry run: nothing was deleted")
        return
    typer.echo(f"{_chaos().store.prune(keep_days)} experiment(s) deleted")


@history_app.command("audit")
def history_audit(limit: Annotated[int, typer.Option(min=1)] = 50) -> None:
    """Show approvals, starts, aborts and cleanups."""
    rows = _chaos().store.audit_log(limit)
    _emit(
        rows,
        lambda: _table(
            "Audit trail",
            ["time", "event", "subject", "detail"],
            [[r["at"], r["event"], r["subject"], r["detail"]] for r in rows],
        ),
    )


def main() -> None:
    try:
        app(standalone_mode=True)
    except ChaosError as exc:
        err.print(f"[red]{type(exc).__name__}:[/] {escape(str(exc))}")
        code = 3 if isinstance(exc, (SafetyViolation, ApprovalError)) else 5 if isinstance(exc, CleanupRequired) else 2
        raise SystemExit(code) from None
