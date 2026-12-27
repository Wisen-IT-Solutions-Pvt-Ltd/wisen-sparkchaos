"""Resilience scores and the risk register. Both are explainable summaries, not failure probabilities."""

from __future__ import annotations

from pydantic import Field

from .models import SEVERITY_WEIGHT, Finding, Model, Outcome, Phase, ResilienceCategory, Severity
from .results import ExperimentResult

METHOD = (
    "Category score = 100 x (severity weight of passed hypotheses) / (weight of all passed and failed hypotheses) over the "
    "completed experiments of that category. Inconclusive results add no score and lower the coverage. The overall "
    "score is the mean of the tested categories, limited to 50 + 50 x (tested categories / all categories), so an "
    "untested category always costs points. Scores are heuristics and not probabilities."
)


class CategoryScore(Model):
    category: ResilienceCategory
    score: float | None = Field(description="None when nothing in this category was measured")
    experiments: list[str] = Field(default_factory=list)
    passed: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)
    not_measured: list[str] = Field(default_factory=list)
    evidence_coverage: float = 0.0
    confidence: str = "none"


class ResilienceScore(Model):
    overall: float | None
    tested_mean: float | None
    coverage: float
    method: str = METHOD
    categories: list[CategoryScore]
    limitations: list[str]

    @property
    def untested(self) -> list[str]:
        return [c.category.value for c in self.categories if c.score is None]

    def summary(self) -> None:
        from .reporting.console import print_score

        print_score(self)

    def show_untested_categories(self) -> None:
        from .reporting.console import print_table

        print_table("Untested categories", ["category"], [[c] for c in self.untested])


def score(results: list[ExperimentResult]) -> ResilienceScore:
    categories = []
    for cat in ResilienceCategory:
        done = [r for r in results if cat.value in r.resilience_categories and r.phase is Phase.COMPLETED]
        passed, failed, missing = [], [], []
        good = total = 0.0
        for r in done:
            for h in r.hypotheses:
                label = f"{r.name}: {h.name}"
                weight = SEVERITY_WEIGHT[h.severity]
                if h.outcome is Outcome.PASSED:
                    passed.append(label)
                    good, total = good + weight, total + weight
                elif h.outcome is Outcome.FAILED:
                    failed.append(label)
                    total += weight
                else:
                    missing.append(label)
        measured = len(passed) + len(failed)
        distinct = len({r.definition["workload"]["identity"] + str(r.definition["faults"]) for r in done})
        categories.append(
            CategoryScore(
                category=cat,
                score=round(100 * good / total, 1) if total else None,
                experiments=[r.id for r in done],
                passed=passed,
                failed=failed,
                not_measured=missing,
                evidence_coverage=round(measured / (measured + len(missing)), 2) if done and measured + len(missing) else 0.0,
                confidence="none" if not total else "low" if distinct < 2 else "medium" if distinct < 4 else "high",
            )
        )
    tested = [c.score for c in categories if c.score is not None]
    coverage = len(tested) / len(categories)
    mean = round(sum(tested) / len(tested), 1) if tested else None
    return ResilienceScore(
        overall=round(min(mean, 50 + 50 * coverage), 1) if mean is not None else None,
        tested_mean=mean,
        coverage=round(coverage, 2),
        categories=categories,
        limitations=[
            "The score covers the workloads and faults that were tested, on the environment they were tested on.",
            "Synthetic faults do not reproduce every effect of a real infrastructure failure.",
        ],
    )


class Risk(Model):
    id: str
    description: str
    severity: Severity
    confidence: str
    category: str
    impact: str
    mitigation: str
    validation: str
    affected: list[str]
    experiment_ids: list[str]


_RISK_RULES = ("EXP", "OBS")


def assess_risks(results: list[ExperimentResult], include_untested: bool = True) -> list[Risk]:
    """Group findings by rule, then add the categories that no experiment covered."""
    grouped: dict[str, tuple[Finding, list[str], list[str]]] = {}
    for r in results:
        for f in r.findings:
            if f.severity is Severity.INFO or f.rule_id.startswith(_RISK_RULES):
                continue
            entry = grouped.setdefault(f.rule_id, (f, [], []))
            entry[1].append(r.id)
            entry[2].append(r.name)
    risks = [
        Risk(
            id=f"RISK-{rule}", description=f"{f.name}: {f.message}", severity=f.severity, confidence=f.confidence,
            category=f.category.value if f.category else "general", impact=f.impact, mitigation=f.remediation,
            validation=f.validation, affected=sorted(set(names)), experiment_ids=ids,
        )
        for rule, (f, ids, names) in grouped.items()
    ]  # fmt: skip
    if include_untested:
        for name in score(results).untested:
            risks.append(
                Risk(
                    id=f"RISK-UNTESTED-{name}",
                    description=f"no completed experiment covers {name.replace('_', ' ')}",
                    severity=Severity.LOW,
                    confidence="high",
                    category=name,
                    impact="Behaviour under this failure is unknown.",
                    mitigation="Run a scenario of this category (`sparkchaos scenarios list`).",
                    validation="The category has a score.",
                    affected=[],
                    experiment_ids=[],
                )
            )
    order = list(Severity)
    return sorted(risks, key=lambda r: (order.index(r.severity), r.id))
