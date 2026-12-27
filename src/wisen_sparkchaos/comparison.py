"""Compare two experiments and decide whether resilience regressed."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from .models import Model, Outcome, Severity
from .results import ExperimentResult
from .utils import human

# metric: (how much worse is tolerated relative to the baseline, absolute noise floor)
DEFAULT_THRESHOLDS: dict[str, tuple[float, float]] = {
    "recovery_seconds": (0.25, 1.0),
    "runtime_increase": (0.0, 0.25),
    "failed_tasks": (0.0, 0.5),
    "stage_retries": (0.0, 0.5),
    "missing_rows": (0.0, 0.5),
    "duplicate_rows": (0.0, 0.5),
    "duplicate_side_effects": (0.0, 0.5),
    "max_call_attempts": (0.0, 0.5),
    "disk_spill_bytes": (0.25, 1e6),
}
# A ratio says little about a job that takes milliseconds, so the time lost to the fault must change by this much too.
MIN_LOST_SECONDS = 1.0
_HARD = {"missing_rows", "duplicate_rows", "duplicate_side_effects"}


class MetricChange(Model):
    metric: str
    baseline: float | bool | None
    candidate: float | bool | None
    regression: bool | None = Field(description="None when one side was not measured")


class Regression(Model):
    subject: str
    severity: Severity
    message: str


class ComparisonReport(Model):
    baseline_id: str
    candidate_id: str
    comparable: bool
    material_differences: list[str] = Field(description="Differences that can explain a change on their own")
    context_differences: list[str] = Field(description="Versions and other context, often the reason for comparing")
    metrics: list[MetricChange]
    regressions: list[Regression]
    improvements: list[str]
    note: str

    @property
    def regressed(self) -> bool:
        return bool(self.regressions)

    def show_regressions(self) -> None:
        from .reporting.console import print_comparison

        print_comparison(self)


def _flat(data: Any, prefix: str = "") -> dict[str, Any]:
    if isinstance(data, dict):
        return {k2: v2 for k, v in data.items() for k2, v2 in _flat(v, f"{prefix}{k}.").items()}
    if isinstance(data, list) and any(isinstance(v, dict) for v in data):
        return {k2: v2 for i, v in enumerate(data) for k2, v2 in _flat(v, f"{prefix}{i}.").items()}
    return {prefix[:-1]: data}


def _lost_seconds(result: ExperimentResult) -> float | None:
    total, normal = result.metric("runtime_seconds"), result.metric("baseline_runtime_seconds")
    return None if total is None or normal is None else float(total) - float(normal)


def compare_experiments(
    baseline: ExperimentResult, candidate: ExperimentResult, thresholds: dict[str, tuple[float, float]] | None = None
) -> ComparisonReport:
    """Single runs are compared, so small timing changes are ignored through the noise floor of each metric."""
    skip = ("name", "description", "tags", "safety", "timeout_seconds", "workload.")
    a, b = _flat(baseline.definition), _flat(candidate.definition)
    material = [
        f"{k}: {human(a.get(k))} -> {human(b.get(k))}"
        for k in sorted(a.keys() | b.keys())
        if a.get(k) != b.get(k) and not k.startswith(skip)
    ]
    if baseline.definition["workload"]["reference"] != candidate.definition["workload"]["reference"]:
        material.append("a different workload was used")
    if baseline.environment.master != candidate.environment.master:
        material.append(f"Spark master: {baseline.environment.master} -> {candidate.environment.master}")
    context = [
        f"{k}: {baseline.versions.get(k)} -> {candidate.versions.get(k)}"
        for k in sorted(baseline.versions.keys() | candidate.versions.keys())
        if baseline.versions.get(k) != candidate.versions.get(k)
    ]
    if baseline.definition["workload"]["identity"] != candidate.definition["workload"]["identity"]:
        context.append("the source code of the workload changed")
    limits = {**DEFAULT_THRESHOLDS, **(thresholds or {})}
    lost_a, lost_b = _lost_seconds(baseline), _lost_seconds(candidate)
    timing_is_noise = lost_a is not None and lost_b is not None and abs(lost_b - lost_a) < MIN_LOST_SECONDS
    changes, regressions, improvements = [], [], []
    for name, (relative, floor) in limits.items():
        x, y = baseline.metric(name), candidate.metric(name)
        worse: bool | None = None
        if x is not None and y is not None:
            delta = float(y) - float(x)
            allowed = max(floor, abs(float(x)) * relative)
            if name == "runtime_increase" and timing_is_noise:
                allowed = float("inf")
            worse = delta > allowed
            if worse:
                level = Severity.CRITICAL if name in _HARD else Severity.MEDIUM
                regressions.append(Regression(subject=name, severity=level, message=f"{human(x)} -> {human(y)}"))
            elif -delta > allowed:
                improvements.append(f"{name}: {human(x)} -> {human(y)}")
        changes.append(MetricChange(metric=name, baseline=x, candidate=y, regression=worse))
    before = {h.name: h for h in baseline.hypotheses}
    for h in candidate.hypotheses:
        old = before.get(h.name)
        if old is None or old.outcome is h.outcome:
            continue
        text = f"{old.outcome} -> {h.outcome}"
        if old.outcome is Outcome.PASSED:
            regressions.append(Regression(subject=f"hypothesis {h.name}", severity=h.severity, message=text))
        elif h.outcome is Outcome.PASSED:
            improvements.append(f"hypothesis {h.name}: {text}")
    for name in before.keys() - {h.name for h in candidate.hypotheses}:
        material.append(f"hypothesis {name!r} is no longer checked")
    if baseline.cleanup.complete and not candidate.cleanup.complete:
        regressions.append(Regression(subject="cleanup", severity=Severity.CRITICAL, message="cleanup is now incomplete"))
    order = list(Severity)
    return ComparisonReport(
        baseline_id=baseline.id, candidate_id=candidate.id, comparable=not material, material_differences=material,
        context_differences=context, metrics=changes,
        regressions=sorted(regressions, key=lambda r: (order.index(r.severity), r.subject)), improvements=improvements,
        note=(
            "The experiments differ in ways that can explain the change on their own." if material
            else "Same experiment and environment. One run each: confirm timing changes with repeated runs."
        ),
    )  # fmt: skip
