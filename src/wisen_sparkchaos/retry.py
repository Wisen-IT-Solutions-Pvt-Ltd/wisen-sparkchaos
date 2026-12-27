"""A bounded retry helper for workloads, and an analyzer for the retry behaviour that was observed."""

from __future__ import annotations

import time
from collections.abc import Callable
from itertools import pairwise
from statistics import median
from typing import Any, TypeVar

from pydantic import Field

from .exceptions import ExperimentAborted
from .models import CallAttempt, Model
from .utils import fingerprint

T = TypeVar("T")


class RetryPolicy(Model):
    """Bounded exponential backoff with repeatable jitter."""

    max_attempts: int = Field(3, ge=1, le=100)
    initial_delay: float = Field(0.1, ge=0)
    multiplier: float = Field(2.0, ge=1)
    max_delay: float = Field(30.0, ge=0)
    jitter: float = Field(0.1, ge=0, le=1)

    def delay(self, attempt: int) -> float:
        """Pause after failed attempt number ``attempt`` (counted from 1)."""
        base = min(self.max_delay, self.initial_delay * self.multiplier ** (attempt - 1))
        spread = int(fingerprint([attempt, self.initial_delay])[:8], 16) / 0xFFFFFFFF
        return base * (1 + self.jitter * spread)

    def run(
        self,
        fn: Callable[[], T],
        retry_on: tuple[type[BaseException], ...] = (OSError,),
        sleep: Callable[[float], Any] = time.sleep,
    ) -> T:
        for attempt in range(1, self.max_attempts + 1):
            try:
                return fn()
            except ExperimentAborted:
                raise
            except retry_on:
                if attempt == self.max_attempts:
                    raise
                sleep(self.delay(attempt))
        raise AssertionError("unreachable")


class RetrySeries(Model):
    """Consecutive attempts of one operation, up to its first success or the end of the run."""

    target: str
    operation: str
    role: str
    attempts: int
    failures: int
    succeeded: bool
    permanent_retried: bool
    intervals: list[float]
    backoff: str  # none | constant | growing | irregular | not_applicable
    duration: float


class RetryReport(Model):
    series: list[RetrySeries]
    total_attempts: int
    failed_attempts: int
    amplification: float = Field(description="Attempts divided by operations; 1.0 means nothing was retried")
    max_attempts: int
    exhausted: list[str]
    unretried_failures: list[str]
    permanent_retried: list[str]
    no_backoff: list[str]


def _backoff(intervals: list[float]) -> str:
    if not intervals:
        return "not_applicable"
    if median(intervals) < 0.005:  # not the maximum: a single scheduling delay must not look like a pause
        return "none"
    if len(intervals) == 1:
        return "constant"
    ratios = [b / a if a > 1e-9 else float("inf") for a, b in pairwise(intervals)]
    if all(r >= 1.3 for r in ratios):
        return "growing"
    return "constant" if all(0.7 <= r <= 1.3 for r in ratios) else "irregular"


def analyze_retries(calls: list[CallAttempt]) -> RetryReport:
    """Group attempts into series and describe each. ``intervals`` are pauses between attempts, without call time."""
    groups: dict[tuple[str, str, str], list[list[CallAttempt]]] = {}
    for call in sorted(calls, key=lambda c: c.started):
        group = groups.setdefault((call.role, call.target, call.operation), [[]])
        if group[-1] and group[-1][-1].ok:
            group.append([])
        group[-1].append(call)
    series: list[RetrySeries] = []
    for (role, target, operation), chains in sorted(groups.items()):
        for chain in chains:
            gaps = [max(0.0, b.started - a.started - a.duration) for a, b in pairwise(chain)]
            series.append(
                RetrySeries(
                    target=target,
                    operation=operation,
                    role=role,
                    attempts=len(chain),
                    failures=sum(not c.ok for c in chain),
                    succeeded=chain[-1].ok,
                    permanent_retried=any(c.permanent for c in chain[:-1]),
                    intervals=[round(g, 6) for g in gaps],
                    backoff=_backoff(gaps),
                    duration=chain[-1].started + chain[-1].duration - chain[0].started,
                )
            )
    total = sum(s.attempts for s in series)

    def names(select: Callable[[RetrySeries], bool]) -> list[str]:
        return sorted({f"{s.target}:{s.operation}" for s in series if select(s)})

    return RetryReport(
        series=series,
        total_attempts=total,
        failed_attempts=sum(s.failures for s in series),
        amplification=round(total / len(series), 3) if series else 1.0,
        max_attempts=max((s.attempts for s in series), default=0),
        exhausted=names(lambda s: not s.succeeded and s.attempts > 1),
        unretried_failures=names(lambda s: not s.succeeded and s.attempts == 1),
        permanent_retried=names(lambda s: s.permanent_retried),
        no_backoff=names(lambda s: s.attempts > 1 and s.backoff == "none"),
    )
