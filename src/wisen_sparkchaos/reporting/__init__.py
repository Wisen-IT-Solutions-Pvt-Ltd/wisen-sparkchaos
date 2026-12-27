"""Report export: HTML, JSON, YAML, Markdown, CSV, text and JUnit XML."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape, quoteattr

import yaml

from ..exceptions import ConfigurationError
from ..models import Outcome, Severity, Verdict
from ..propagation import graph_dict
from ..results import ExperimentResult
from ..scoring import assess_risks, score
from ..utils import human

FORMATS = {"html": ".html", "json": ".json", "yaml": ".yaml", "markdown": ".md", "csv": ".csv", "text": ".txt", "junit": ".xml"}
_BY_SUFFIX = {**{v: k for k, v in FORMATS.items()}, ".yml": "yaml", ".htm": "html"}


def export(results: list[ExperimentResult], path: str | Path, fmt: str | None = None, title: str = "Resilience report") -> Path:
    out = Path(path)
    kind = fmt or _BY_SUFFIX.get(out.suffix.lower())
    if kind is None:
        raise ConfigurationError(f"cannot tell the format from {out.name!r}; pass fmt as one of {', '.join(FORMATS)}")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(results, kind, title), encoding="utf-8", newline="\n")
    return out


def render(results: list[ExperimentResult], fmt: str, title: str = "Resilience report") -> str:
    if fmt == "json":
        return json.dumps(document(results, title), indent=2) + "\n"
    if fmt == "yaml":
        return yaml.safe_dump(document(results, title), sort_keys=False, allow_unicode=True)
    if fmt == "junit":
        return _junit(results, title)
    if fmt == "csv":
        return _csv(results)
    if fmt in ("html", "markdown", "text"):
        return _template(results, fmt, title)
    raise ConfigurationError(f"unknown report format {fmt!r}; available: {', '.join(FORMATS)}")


def document(results: list[ExperimentResult], title: str) -> dict[str, Any]:
    return {
        "schema": "wisen-sparkchaos-report/1",
        "title": title,
        "score": score(results).model_dump(mode="json"),
        "risks": [r.model_dump(mode="json") for r in assess_risks(results, include_untested=False)],
        "experiments": [{**r.model_dump(mode="json"), "propagation": graph_dict(r)} for r in results],
    }


def _csv(results: list[ExperimentResult]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(
        ["experiment_id", "experiment", "verdict", "phase", "hypothesis", "metric", "outcome", "expected", "observed", "severity"]
    )
    for r in results:
        for h in r.hypotheses:
            row = [r.id, r.name, r.verdict, r.phase, h.name, h.metric, h.outcome, h.expected, h.observed, h.severity]
            w.writerow([_formula_safe(str(v)) for v in row])
    return buf.getvalue()


def _formula_safe(text: str) -> str:
    """Spreadsheets execute cells that start with these characters."""
    return "'" + text if text[:1] in ("=", "+", "-", "@", "\t") else text


def _xml(text: str) -> str:
    return "".join(c for c in text if c in "\t\n\r" or ord(c) >= 32)


def _junit(results: list[ExperimentResult], title: str) -> str:
    """One test suite per experiment and one case per hypothesis. Inconclusive counts as an error, never as a pass."""
    suites, totals = [], [0, 0, 0]
    for r in results:
        cases, failures, errors = [], 0, 0
        for h in r.hypotheses:
            head = f"    <testcase classname={quoteattr(_xml(r.name))} name={quoteattr(_xml(h.name))}"
            message = quoteattr(_xml(f"expected {h.expected}, observed {h.observed}"))
            if h.outcome is Outcome.PASSED:
                cases.append(f"{head}/>")
                continue
            tag = "failure" if h.outcome is Outcome.FAILED else "error"
            failures, errors = failures + (tag == "failure"), errors + (tag == "error")
            cases.append(f"{head}><{tag} message={message}>{escape(_xml(h.reason or h.outcome.value))}</{tag}></testcase>")
        ok = r.cleanup.complete
        errors += not ok
        body = "" if ok else f'<error message="cleanup incomplete">{escape(_xml("; ".join(r.cleanup.checklist())))}</error>'
        cases.append(f'    <testcase classname={quoteattr(_xml(r.name))} name="cleanup">{body}</testcase>')
        seconds = sum(x.duration_seconds for x in r.runs)
        suites.append(
            f'  <testsuite name={quoteattr(_xml(r.name))} tests="{len(cases)}" failures="{failures}" errors="{errors}" '
            f'time="{seconds:.3f}" timestamp={quoteattr(r.started_at)}>\n' + "\n".join(cases) + "\n  </testsuite>"
        )
        totals = [totals[0] + len(cases), totals[1] + failures, totals[2] + errors]
    head = f'<testsuites name={quoteattr(_xml(title))} tests="{totals[0]}" failures="{totals[1]}" errors="{totals[2]}">'
    return "\n".join(['<?xml version="1.0" encoding="UTF-8"?>', head, *suites, "</testsuites>", ""])


def _template(results: list[ExperimentResult], fmt: str, title: str) -> str:
    from jinja2 import Environment, PackageLoader, StrictUndefined

    env = Environment(
        loader=PackageLoader("wisen_sparkchaos", "templates"), autoescape=fmt == "html", undefined=StrictUndefined,
        trim_blocks=True, lstrip_blocks=True,
    )  # fmt: skip  # nosec B701 - autoescape is on for HTML; the other formats are plain text
    env.filters["human"] = human
    env.filters["cell"] = lambda v: str(v).replace("|", "\\|").replace("\n", " ")
    counts = {v.value: sum(r.verdict is v for r in results) for v in Verdict}
    severe = [f for r in results for f in r.findings if f.severity in (Severity.CRITICAL, Severity.HIGH)]
    name = {"html": "report.html.j2", "markdown": "report.md.j2", "text": "report.txt.j2"}[fmt]
    text = env.get_template(name).render(
        title=title, results=results, counts=counts, severe=severe, score=score(results),
        risks=assess_risks(results, include_untested=False), graphs={r.id: graph_dict(r) for r in results},
    )  # fmt: skip
    return text.rstrip() + "\n"
