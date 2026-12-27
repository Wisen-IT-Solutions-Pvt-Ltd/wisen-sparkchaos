"""Steady-state hypotheses. A metric that was not measured never counts as a pass."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, Literal

from pydantic import ConfigDict, Field

from .models import HypothesisResult, Metric, Model, Outcome, Severity, Verdict
from .utils import callable_identity, human

Operator = Literal["<=", "<", ">=", ">", "==", "!="]
_OPS: dict[str, Callable[[Any, Any], bool]] = {
    "<=": lambda a, b: a <= b,
    "<": lambda a, b: a < b,
    ">=": lambda a, b: a >= b,
    ">": lambda a, b: a > b,
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
}


class Hypothesis(Model):
    """One measurable expectation: ``metric operator threshold``.

    With ``relative_to_baseline`` the threshold is multiplied by the ``baseline_<metric>`` value.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)
    metric: str
    operator: Operator
    threshold: float | bool
    name: str = ""
    severity: Severity = Severity.HIGH
    relative_to_baseline: bool = False

    def evaluate(self, metrics: dict[str, Metric]) -> HypothesisResult:
        name = self.name or self.metric
        expected = f"{self.operator} {human(self.threshold)}"
        threshold: Any = self.threshold

        def result(outcome: Outcome, observed: str, reason: str = "") -> HypothesisResult:
            return HypothesisResult(
                name=name, metric=self.metric, outcome=outcome, expected=expected, observed=observed,
                severity=self.severity, reason=reason,
            )  # fmt: skip

        metric = metrics.get(self.metric)
        if metric is None:
            return result(Outcome.UNSUPPORTED, "no such metric", f"{self.metric} is not collected by this experiment")
        if metric.value is None:
            return result(Outcome.INCONCLUSIVE, "not measured", metric.note)
        if self.relative_to_baseline:
            expected += " x baseline"
            base = metrics.get(f"baseline_{self.metric}")
            if base is None or base.value is None:
                return result(Outcome.INCONCLUSIVE, human(metric.value), "no baseline value to compare with")
            threshold = float(self.threshold) * float(base.value)
        ok = _OPS[self.operator](metric.value, threshold)
        return result(Outcome.PASSED if ok else Outcome.FAILED, human(metric.value), metric.note)


class SteadyState(Model):
    """The expected behaviour under the fault. Fields left as None are not checked.

    ``fails_with`` states the opposite expectation: the job must stop with an error that matches this
    regular expression instead of publishing bad data.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, arbitrary_types_allowed=True)

    job_completes: bool | None = None
    recovers: bool | None = None
    output_equivalent: bool | None = None
    schema_preserved: bool | None = None
    fails_with: str | None = None
    max_runtime_increase: float | None = Field(None, ge=0)
    max_recovery_seconds: float | None = Field(None, ge=0)
    max_task_retries: int | None = Field(None, ge=0)
    max_stage_retries: int | None = Field(None, ge=0)
    max_failure_rate: float | None = Field(None, ge=0, le=1)
    max_missing_rows: int | None = Field(None, ge=0)
    max_duplicate_rows: int | None = Field(None, ge=0)
    max_duplicate_side_effects: int | None = Field(None, ge=0)
    max_call_attempts: int | None = Field(None, ge=1)
    extra: tuple[Hypothesis, ...] = ()
    checks: dict[str, Callable[[Any], bool]] = Field(default_factory=dict)

    def hypotheses(self) -> list[Hypothesis]:
        c, h = Severity.CRITICAL, Severity.HIGH
        table: list[tuple[str, str, Operator, Any, Severity]] = [
            ("job completes", "job_completes", "==", self.job_completes, c),
            ("workload recovers", "recovered", "==", self.recovers, c),
            ("output is equivalent", "output_equivalent", "==", self.output_equivalent, c),
            ("schema is preserved", "schema_preserved", "==", self.schema_preserved, h),
            ("runtime increase", "runtime_increase", "<=", self.max_runtime_increase, Severity.MEDIUM),
            ("recovery time", "recovery_seconds", "<=", self.max_recovery_seconds, h),
            ("failed task attempts", "failed_tasks", "<=", self.max_task_retries, Severity.MEDIUM),
            ("stage retries", "stage_retries", "<=", self.max_stage_retries, Severity.MEDIUM),
            ("task failure rate", "task_failure_rate", "<=", self.max_failure_rate, h),
            ("missing rows", "missing_rows", "<=", self.max_missing_rows, c),
            ("duplicate rows", "duplicate_rows", "<=", self.max_duplicate_rows, c),
            ("duplicate side effects", "duplicate_side_effects", "<=", self.max_duplicate_side_effects, c),
            ("attempts per call", "max_call_attempts", "<=", self.max_call_attempts, Severity.MEDIUM),
        ]
        out = [Hypothesis(name=n, metric=m, operator=op, threshold=v, severity=s) for n, m, op, v, s in table if v is not None]
        if self.fails_with is not None:
            out.append(Hypothesis(name="fails loudly", metric="failed_as_expected", operator="==", threshold=True, severity=c))
        out += [
            Hypothesis(name=f"check: {k}", metric=f"check:{k}", operator="==", threshold=True, severity=c)
            for k in sorted(self.checks)
        ]
        return out + list(self.extra)

    def matches_failure(self, error: str) -> bool:
        return self.fails_with is not None and re.search(self.fails_with, error) is not None

    def needs_output(self) -> bool:
        return bool(
            self.checks
            or self.output_equivalent is not None
            or self.schema_preserved is not None
            or self.max_missing_rows is not None
            or self.max_duplicate_rows is not None
        )

    def definition(self) -> dict[str, Any]:
        data = self.model_dump(mode="json", exclude={"checks"}, exclude_none=True)
        if not data.get("extra"):
            data.pop("extra", None)
        if self.checks:
            data["checks"] = {k: callable_identity(v) for k, v in sorted(self.checks.items())}
        return data


def verdict(results: list[HypothesisResult]) -> Verdict:
    """Failed if anything failed; passed only when something was evaluated and everything passed."""
    outcomes = {r.outcome for r in results}
    if Outcome.FAILED in outcomes:
        return Verdict.FAILED
    return Verdict.PASSED if outcomes == {Outcome.PASSED} else Verdict.INCONCLUSIVE
