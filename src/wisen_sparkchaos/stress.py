"""Bounded load ramps: run a workload with growing input until it fails or a limit is reached."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from itertools import pairwise
from typing import TYPE_CHECKING, Any

from pydantic import Field

from . import sparkio
from .engine import invoke, remove_tree
from .exceptions import ApprovalError, ConfigurationError, ExperimentAborted, SafetyViolation
from .models import Model
from .runtime import AbortSignal, ChaosContext, FaultRuntime, Watchdog
from .safety import BlastRadius, admin_policy, evaluate, require
from .security import redact_text
from .utils import new_id

if TYPE_CHECKING:
    from .chaos import SparkChaos


class LoadStep(Model):
    rows: int
    completed: bool
    seconds: float
    rows_per_second: float | None
    spark: dict[str, float] = Field(default_factory=dict)
    error: str | None = None


class LoadReport(Model):
    steps: list[LoadStep]
    stopped: str

    @property
    def largest_passing(self) -> int | None:
        return max((s.rows for s in self.steps if s.completed), default=None)

    def summary(self) -> None:
        from .reporting.console import print_table

        rows = [[f"{s.rows:,}", "yes" if s.completed else "no", f"{s.seconds:.2f}",
                 f"{s.rows_per_second:,.0f}" if s.rows_per_second else "-", s.error or ""] for s in self.steps]  # fmt: skip
        print_table(f"Load ramp ({self.stopped})", ["rows", "completed", "seconds", "rows/s", "error"], rows)


def load_ramp(
    chaos: SparkChaos, workload: Callable[..., Any], rows: Sequence[int], *, max_step_seconds: float = 120,
    max_total_seconds: float = 600, approved: bool = False,
) -> LoadReport:  # fmt: skip
    """Run ``workload(ctx)`` once per entry of ``rows``; the workload generates ``int(ctx.scale)`` input rows.

    Stops at the first failure and after the first step that took longer than ``max_step_seconds``. A step that is
    still running after ``max_total_seconds`` is cancelled. No fault is injected.
    """
    policy = chaos.policy.tightened_by(admin_policy())
    if not rows or any(b <= a for a, b in pairwise(rows)) or rows[0] < 1:
        raise ConfigurationError("rows must be positive and strictly increasing")
    if rows[-1] > policy.max_dataset_rows:
        raise SafetyViolation(f"{rows[-1]:,} rows exceed safety.max_dataset_rows ({policy.max_dataset_rows:,})")
    require(evaluate(policy, chaos.environment, [], BlastRadius(), max_total_seconds))
    if policy.require_approval and not approved:
        raise ApprovalError("a load ramp needs approved=True")
    load_id = new_id("load")
    chaos.store.audit("load_ramp_started", load_id, f"rows={list(rows)}")
    run_dir = chaos.store.runs / load_id
    signal = AbortSignal()
    rt = FaultRuntime(
        experiment_id=load_id, run_dir=run_dir, spark=chaos.spark, faults=[], signal=signal, save_action=lambda a: None
    )
    steps: list[LoadStep] = []
    stopped = "all steps completed"
    group = [""]

    def cancel() -> None:
        if chaos.spark is not None and group[0]:
            sparkio.cancel_group(chaos.spark, group[0])

    dog = Watchdog(
        signal, deadline=time.monotonic() + max_total_seconds, abort_file=chaos.store.abort_file(load_id),
        tick=lambda: None, excess=lambda: None, on_abort=cancel, heartbeat=lambda: None,
    )  # fmt: skip
    try:
        with dog:
            for i, n in enumerate(rows):
                ctx = ChaosContext(rt, "load", run_dir / "artifacts" / str(i), faulty=False, scale=float(n))
                group[0] = f"sparkchaos-{load_id}-{i}"
                if chaos.spark is not None:
                    sparkio.set_group(chaos.spark, group[0], f"sparkchaos load ramp: {n} rows")
                t0, error = time.monotonic(), None
                try:
                    out = invoke(workload, ctx)
                    if sparkio.is_dataframe(out):
                        out.write.format("noop").mode("overwrite").save()
                except ExperimentAborted:
                    raise
                except Exception as exc:  # noqa: BLE001 - a failing step is the result
                    error = redact_text(f"{type(exc).__name__}: {exc}", 500)
                seconds = time.monotonic() - t0
                signal.check()
                stats = sparkio.group_metrics(chaos.spark, group[0])[0] if chaos.spark is not None else {}
                steps.append(
                    LoadStep(
                        rows=n,
                        completed=error is None,
                        seconds=round(seconds, 4),
                        spark=stats,
                        error=error,
                        rows_per_second=round(n / seconds, 1) if seconds and not error else None,
                    )
                )
                if error or seconds > max_step_seconds:
                    stopped = f"failed at {n:,} rows" if error else f"step over {max_step_seconds:g} s at {n:,} rows"
                    break
    except ExperimentAborted as exc:
        stopped = f"aborted: {exc}"
    finally:
        if chaos.spark is not None:
            sparkio.clear_group(chaos.spark)
        remove_tree(run_dir)
    return LoadReport(steps=steps, stopped=stopped)
