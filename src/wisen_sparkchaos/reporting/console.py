"""Human-readable terminal output."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table

from ..utils import human

if TYPE_CHECKING:
    from ..campaign import CampaignReport
    from ..comparison import ComparisonReport
    from ..results import ExperimentResult
    from ..scoring import ResilienceScore

_COLOR = {
    "passed": "green", "failed": "red", "inconclusive": "yellow", "not_evaluated": "yellow", "unsupported": "yellow",
    "completed": "green", "aborted": "yellow", "cleanup_required": "red", "critical": "red", "high": "red",
    "medium": "yellow", "low": "cyan",
}  # fmt: skip


def _console() -> Console:
    return Console()


def _c(value: Any) -> str:
    text = escape(str(value))
    color = _COLOR.get(str(value))
    return f"[{color}]{text}[/]" if color else text


def print_table(title: str, columns: list[str], rows: list[list[Any]], console: Console | None = None) -> None:
    table = Table(title=escape(title), title_justify="left")
    for i, c in enumerate(columns):
        table.add_column(c, overflow="fold", no_wrap=i == 0 and len(columns) > 3)
    for row in rows:
        table.add_row(*[_c("" if v is None else v) for v in row])
    (console or _console()).print(table)


def print_plan(plan: dict[str, Any], only: str | None = None) -> None:
    con = _console()
    if only in (None, "targets"):
        print_table("Targets", ["target"], [[t] for t in plan["targets"]] or [["none"]], con)
    if only in (None, "blast_radius"):
        rows = [[k, human(v)] for k, v in plan["blast_radius"].items() if v]
        print_table("Blast radius (planned)", ["dimension", "at most"], rows, con)
    if only in (None, "checks"):
        rows = [[c["id"], "passed" if c["passed"] else "failed", c["message"]] for c in plan["checks"]]
        print_table("Safety checks", ["check", "result", "detail"], rows, con)
    if only is None:
        for w in plan["warnings"]:
            con.print(f"[yellow]warning:[/] {escape(w)}")
        state = "safe to approve" if plan["safe"] else "REJECTED by safety checks"
        con.print(
            Panel(escape(f"{plan['id']}: {state}\nfingerprint {plan['fingerprint'][:16]}, valid until {plan['expires_at']}"))
        )


def print_result(r: ExperimentResult, only: str | None = None) -> None:
    con = _console()
    if only is None:
        runs = ", ".join(f"{x.role} {x.duration_seconds:.2f} s{'' if x.completed else ' (failed)'}" for x in r.runs)
        faults = ", ".join(f"{f['type']} ({f['category']})" for f in r.fault_fidelity)
        body = f"{escape(r.name)}: {_c(r.verdict)}  (procedure {_c(r.phase)})\n{escape(r.id)}\nfault: {escape(faults)}\nruns: {escape(runs)}"
        if r.reason:
            body += f"\nreason: {escape(r.reason)}"
        con.print(Panel(body, title="wisen-sparkchaos"))
    if only in (None, "hypotheses"):
        rows = [[h.name, h.outcome, h.expected, h.observed, h.reason] for h in r.hypotheses]
        print_table("Hypotheses", ["hypothesis", "outcome", "expected", "observed", "note"], rows, con)
    if only in (None, "recovery"):
        names = (
            "recovery_seconds",
            "runtime_seconds",
            "baseline_runtime_seconds",
            "runtime_increase",
            "failed_tasks",
            "stage_retries",
        )
        rows = [[n, human(r.metrics[n].value), r.metrics[n].unit, r.metrics[n].note] for n in names if n in r.metrics]
        print_table("Recovery", ["metric", "value", "unit", "note"], rows, con)
    if only in (None, "findings") and r.findings:
        rows = [[f.severity, f.rule_id, f"{f.name}: {f.message}", f.remediation] for f in r.findings]
        print_table("Findings", ["severity", "rule", "finding", "what to do"], rows, con)
    if only in (None, "cleanup"):
        state = "complete and verified" if r.cleanup.complete else "INCOMPLETE"
        con.print(f"cleanup: {state} ({len(r.cleanup.actions)} action(s))")
        for item in r.cleanup.checklist():
            con.print(f"  [red]open:[/] {escape(item)}")


def print_campaign(report: CampaignReport) -> None:
    rows = [
        [r.name, r.verdict, r.phase, "; ".join(f.rule_id for f in r.findings if f.severity.value != "informational")]
        for r in report.results
    ]
    rows += [[n, "not run", "", report.stopped] for n in report.not_run]
    print_table(f"Campaign {report.name}: {report.verdict}", ["experiment", "verdict", "phase", "findings"], rows)


def print_comparison(c: ComparisonReport) -> None:
    con = _console()
    for d in c.material_differences:
        con.print(f"[yellow]material difference:[/] {escape(d)}")
    for d in c.context_differences:
        con.print(f"context: {escape(d)}")
    rows = [[r.severity, r.subject, r.message] for r in c.regressions]
    print_table("Regressions" if rows else "No regression found", ["severity", "subject", "change"], rows, con)
    for i in c.improvements:
        con.print(f"[green]improved:[/] {escape(i)}")
    con.print(escape(c.note))


def print_score(s: ResilienceScore) -> None:
    con = _console()
    rows = [
        [
            c.category,
            human(c.score) if c.score is not None else "untested",
            len(c.passed),
            len(c.failed),
            len(c.not_measured),
            c.confidence,
        ]
        for c in s.categories
    ]
    print_table(
        f"Resilience score: {human(s.overall)} of 100",
        ["category", "score", "passed", "failed", "not measured", "confidence"],
        rows,
        con,
    )
    con.print(f"coverage: {s.coverage:.0%} of categories. {escape(s.method)}")
