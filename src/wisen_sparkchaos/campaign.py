"""Campaigns: several experiments run one after the other, each cleaned up before the next one starts."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import Field, ValidationError

from .exceptions import ConfigurationError
from .experiment import Experiment, Plan, experiment_from_dict
from .models import Model, Phase, Severity, Verdict
from .results import ExperimentResult
from .scoring import ResilienceScore, Risk, assess_risks, score
from .security import contained, load_document
from .utils import new_id

if TYPE_CHECKING:
    from .chaos import SparkChaos


class CampaignReport(Model):
    id: str
    name: str
    results: list[ExperimentResult]
    not_run: list[str] = Field(default_factory=list)
    stopped: str = ""

    @property
    def verdict(self) -> Verdict:
        verdicts = {r.verdict for r in self.results}
        if Verdict.FAILED in verdicts:
            return Verdict.FAILED
        return Verdict.PASSED if verdicts == {Verdict.PASSED} and not self.not_run else Verdict.INCONCLUSIVE

    def assert_hypotheses_passed(self) -> None:
        problems = []
        for r in self.results:
            try:
                r.assert_hypotheses_passed()
            except AssertionError as exc:
                problems.append(str(exc))
        problems += [f"experiment {n!r} did not run: {self.stopped}" for n in self.not_run]
        if problems or not self.results:
            raise AssertionError("\n".join(problems) or "the campaign ran no experiment")

    def assert_cleanup_complete(self) -> None:
        for r in self.results:
            r.assert_cleanup_complete()

    def score(self) -> ResilienceScore:
        return score(self.results)

    def risks(self) -> list[Risk]:
        return assess_risks(self.results)

    def summary(self) -> None:
        from .reporting.console import print_campaign

        print_campaign(self)

    def export(self, path: str | Path, fmt: str | None = None) -> Path:
        from .reporting import export

        return export(self.results, path, fmt, title=self.name)


class Campaign:
    def __init__(
        self,
        chaos: SparkChaos,
        name: str,
        experiments: list[Experiment],
        *,
        stop_on_critical_failure: bool = False,
        repeat: int = 1,
    ) -> None:
        if not experiments:
            raise ConfigurationError("a campaign needs at least one experiment")
        if not 1 <= repeat <= 50:
            raise ConfigurationError("repeat must be 1 to 50")
        self.chaos, self.name, self.experiments = chaos, name, experiments
        self.stop_on_critical_failure, self.repeat = stop_on_critical_failure, repeat
        self.id = new_id("camp")

    def plan(self) -> list[Plan]:
        """Plan every experiment without running any."""
        return [self.chaos.plan(e) for e in self.experiments]

    def run(self, approved: bool = False) -> CampaignReport:
        """All plans must be safe before the first fault is injected."""
        from .safety import require

        for plan in self.plan():
            require(plan.checks)
        queue = [e for _ in range(self.repeat) for e in self.experiments]
        report = CampaignReport(id=self.id, name=self.name, results=[])
        self.chaos.store.save_campaign(self.id, self.name, {"experiments": [e.definition() for e in self.experiments]})
        for i, exp in enumerate(queue):
            result = self.chaos.execute(self.chaos.plan(exp), approved=approved, campaign_id=self.id)
            report.results.append(result)
            critical = any(h.severity is Severity.CRITICAL and h.outcome.value == "failed" for h in result.hypotheses)
            if result.phase is Phase.CLEANUP_REQUIRED:
                report.stopped = f"cleanup of {result.id} is incomplete"
            elif result.phase is Phase.ABORTED:
                report.stopped = f"{result.id} was aborted"
            elif critical and self.stop_on_critical_failure:
                report.stopped = f"{result.id} failed a critical hypothesis"
            if report.stopped:
                report.not_run = [e.name for e in queue[i + 1 :]]
                break
        return report


class CampaignFile(Model):
    name: str
    description: str = ""
    stop_on_critical_failure: bool = False
    repeat: int = Field(1, ge=1, le=50)
    experiments: list[str | dict[str, Any]] = Field(min_length=1)


def load_campaign_file(path: str | Path) -> tuple[CampaignFile, list[Experiment]]:
    """Entries are inline definitions or paths relative to the campaign file, which they cannot leave."""
    file = Path(path)
    data = load_document(file)
    try:
        doc = CampaignFile.model_validate(data.get("campaign", data))
    except ValidationError as exc:
        lines = [f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()]
        raise ConfigurationError("invalid campaign: " + "; ".join(lines)) from exc
    experiments = []
    for entry in doc.experiments:
        content = load_document(contained(file.parent, entry)) if isinstance(entry, str) else entry
        experiments.append(experiment_from_dict(content).experiment)
    return doc, experiments
