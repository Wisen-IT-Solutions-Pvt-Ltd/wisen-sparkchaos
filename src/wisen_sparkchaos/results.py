"""The experiment result: a self-contained, serializable record."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pydantic import Field

from .consistency import ConsistencyReport
from .models import (
    SCHEMA_VERSION,
    CallAttempt,
    CleanupReport,
    Evidence,
    Finding,
    HypothesisResult,
    Metric,
    Model,
    Outcome,
    Phase,
    RunRecord,
    Transition,
    Verdict,
)
from .retry import RetryReport
from .safety import BlastRadius, Environment


class ExperimentResult(Model):
    schema_version: str = SCHEMA_VERSION
    id: str
    name: str
    campaign_id: str | None = None
    verdict: Verdict
    phase: Phase
    reason: str = ""
    started_at: str
    finished_at: str
    environment: Environment
    versions: dict[str, str] = Field(default_factory=dict)
    definition: dict[str, Any]
    plan_fingerprint: str
    approval: dict[str, Any] | None = None
    blast_radius_planned: BlastRadius
    blast_radius_observed: dict[str, int] = Field(default_factory=dict)
    safety_checks: list[dict[str, Any]] = Field(default_factory=list)
    fault_fidelity: list[dict[str, str]] = Field(default_factory=list)
    resilience_categories: list[str] = Field(default_factory=list)
    transitions: list[Transition] = Field(default_factory=list)
    runs: list[RunRecord] = Field(default_factory=list)
    metrics: dict[str, Metric] = Field(default_factory=dict)
    hypotheses: list[HypothesisResult] = Field(default_factory=list)
    consistency: ConsistencyReport | None = None
    calls: list[CallAttempt] = Field(default_factory=list)
    retries: RetryReport | None = None
    checkpoints: dict[str, str] = Field(default_factory=dict)
    recovery_point: float | None = None
    failure_time: float | None = None
    events: list[dict[str, Any]] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)
    findings: list[Finding] = Field(default_factory=list)
    cleanup: CleanupReport
    limitations: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)

    @property
    def passed(self) -> bool:
        return self.verdict is Verdict.PASSED and self.phase is Phase.COMPLETED

    def metric(self, name: str) -> float | bool | None:
        m = self.metrics.get(name)
        return m.value if m else None

    def assert_hypotheses_passed(self) -> None:
        """Raise AssertionError unless every hypothesis was evaluated and passed."""
        if not self.passed:
            bad = [f"{h.name}: {h.outcome} (expected {h.expected}, observed {h.observed}{'; ' + h.reason if h.reason else ''})"
                   for h in self.hypotheses if h.outcome is not Outcome.PASSED]  # fmt: skip
            detail = "\n  ".join(bad + ([self.reason] if self.reason else []))
            raise AssertionError(f"experiment {self.name!r} is {self.verdict} ({self.phase})\n  {detail}")

    def assert_cleanup_complete(self) -> None:
        if not self.cleanup.complete:
            raise AssertionError("cleanup is incomplete:\n  " + "\n  ".join(self.cleanup.checklist()))

    def _show(self, only: str | None = None) -> None:
        from .reporting.console import print_result

        print_result(self, only=only)

    def summary(self) -> None:
        self._show()

    def show_hypotheses(self) -> None:
        self._show("hypotheses")

    def show_recovery_metrics(self) -> None:
        self._show("recovery")

    def show_cleanup_status(self) -> None:
        self._show("cleanup")

    def show_findings(self) -> None:
        self._show("findings")

    def export(self, path: str | Path, fmt: str | None = None) -> Path:
        """Write a report. The format follows the file extension unless ``fmt`` is given."""
        from .reporting import export

        return export([self], path, fmt, title=self.name)

    def propagation(self) -> Any:
        """The failure propagation graph (a networkx DiGraph)."""
        from .propagation import build_graph

        return build_graph(self)
