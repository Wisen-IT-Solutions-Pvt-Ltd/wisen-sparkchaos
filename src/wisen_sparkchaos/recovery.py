"""Recovery objectives (RTO and RPO) evaluated from recorded evidence only."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from .models import Model, Outcome, Phase
from .results import ExperimentResult
from .utils import human


class RecoveryObjectives(Model):
    rto_seconds: float | None = Field(None, gt=0)
    rpo_seconds: float | None = Field(None, ge=0)
    require_output_consistency: bool = False


class ObjectiveResult(Model):
    objective: str
    outcome: Outcome
    target: str
    observed: str
    reason: str = ""


class RecoveryReport(Model):
    experiment_id: str
    objectives: list[ObjectiveResult]
    manual_steps: list[str] = Field(default_factory=list)

    @property
    def compliant(self) -> bool:
        """True only when every objective was measured and met."""
        return bool(self.objectives) and all(o.outcome is Outcome.PASSED for o in self.objectives)

    def summary(self) -> None:
        from .reporting.console import print_table

        rows = [[o.objective, o.outcome.value, o.target, o.observed, o.reason] for o in self.objectives]
        print_table("Recovery objectives", ["objective", "outcome", "target", "observed", "note"], rows)


def evaluate_recovery(result: ExperimentResult, objectives: RecoveryObjectives) -> RecoveryReport:
    """RPO needs ``ctx.record_recovery_point``: a successful restart alone says nothing about lost data."""
    out: list[ObjectiveResult] = []

    def add(name: str, value: float | None, limit: float, why: str) -> None:
        outcome = Outcome.INCONCLUSIVE if value is None else Outcome.PASSED if value <= limit else Outcome.FAILED
        out.append(
            ObjectiveResult(
                objective=name,
                outcome=outcome,
                target=f"<= {human(float(limit))} s",
                observed="not measured" if value is None else f"{human(value)} s",
                reason=why if value is None else "",
            )
        )

    def number(value: Any) -> float | None:
        return None if value is None else float(value)

    finished = result.phase is Phase.COMPLETED
    if objectives.rto_seconds is not None:
        metric = result.metrics.get("recovery_seconds")
        why = "the experiment did not complete" if not finished else metric.note if metric else "no recovery was measured"
        add("RTO", number(metric.value) if metric and finished else None, objectives.rto_seconds, why)
    if objectives.rpo_seconds is not None:
        gap = None
        if finished and result.recovery_point is not None and result.failure_time is not None:
            gap = max(0.0, round(result.failure_time - result.recovery_point, 3))
        add("RPO", gap, objectives.rpo_seconds, "the workload did not report a recovery point (ctx.record_recovery_point)")
    if objectives.require_output_consistency:
        same = result.metric("output_equivalent") if finished else None
        outcome = Outcome.INCONCLUSIVE if same is None else Outcome.PASSED if same else Outcome.FAILED
        out.append(
            ObjectiveResult(
                objective="output consistency",
                outcome=outcome,
                target="equivalent to the baseline",
                observed=human(same),
                reason="" if same is not None else "the output was not compared",
            )
        )
    return RecoveryReport(experiment_id=result.id, objectives=out, manual_steps=result.cleanup.checklist())
