"""Structured Streaming experiments with a replayable file source, an isolated checkpoint and an isolated sink."""

from __future__ import annotations

import json
import os
import shutil
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import Field

from ._worker import unit_hash
from .exceptions import ConfigurationError, SimulatedInterruption, SimulatedIOError
from .experiment import Experiment, RestartPolicy
from .faults.base import CallEffect, Fault, register_fault
from .hypotheses import SteadyState
from .models import FaultCategory, ResilienceCategory

if TYPE_CHECKING:
    from .chaos import SparkChaos
    from .results import ExperimentResult
    from .runtime import ChaosContext, FaultRuntime

R = ResilienceCategory
Batches = Sequence[Sequence[dict[str, Any]]]
_INPUT = {"duplicate_events", "missing_events", "out_of_order", "malformed_events", "input_spike"}


@register_fault
class StreamFault(Fault):
    """A failure in a query built with :func:`streaming_workload`.

    * ``batch_failure``: micro-batch ``at_batch`` fails before the sink writes;
    * ``sink_failure_after_write``: the sink writes, then the batch fails, so Spark runs it again;
    * ``checkpoint_loss``: as above, and the checkpoint is lost before the restart, so all input is read again;
    * ``source_interruption``: events after ``at_batch`` arrive ``delay_seconds`` later;
    * ``duplicate_events``, ``missing_events``, ``malformed_events``: a seeded ``fraction`` of the events;
    * ``out_of_order``: events are shuffled across batches; ``input_spike``: all events arrive in one batch.
    """

    type: ClassVar[str] = "stream"
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    resilience: ClassVar[tuple[R, ...]] = (R.STREAMING,)
    mechanism: ClassVar[str] = "the foreachBatch sink raises, or the replayed input files are changed"
    fidelity: ClassVar[str] = "a real query failure and a real restart from a real checkpoint; no broker is involved"
    cleanup: ClassVar[str] = "source, checkpoint and sink are in the run directory, which is removed"
    limitations: ClassVar[tuple[str, ...]] = (
        "Kafka offsets, consumer groups and broker failures are not simulated",
        "streaming jobs run on Spark's stream thread, so per-run Spark task counters do not include them",
    )

    mode: Literal[
        "batch_failure", "sink_failure_after_write", "checkpoint_loss", "source_interruption", "duplicate_events",
        "missing_events", "malformed_events", "out_of_order", "input_spike",
    ] = "batch_failure"  # fmt: skip
    at_batch: int = Field(1, ge=0)
    fraction: float = Field(0.2, gt=0, le=1)
    delay_seconds: float = Field(1.0, ge=0, le=300)

    def targets(self) -> list[str]:
        return ["stream:input" if self.mode in _INPUT or self.mode == "source_interruption" else "stream:sink"]

    def _impact(self) -> dict[str, Any]:
        return {"record_fraction": self.fraction} if self.mode in _INPUT else {}

    def categories(self) -> tuple[R, ...]:
        extra = {"checkpoint_loss": R.CHECKPOINT, "sink_failure_after_write": R.IDEMPOTENCY}.get(self.mode)
        return (R.STREAMING, extra) if extra else (R.STREAMING,)

    def on_call(self, rt: FaultRuntime, target: str, operation: str) -> CallEffect | None:
        if target != "stream:sink" or operation != f"batch-{self.at_batch}" or not rt.active(self):
            return None
        if self.mode not in ("batch_failure", "sink_failure_after_write", "checkpoint_loss") or rt.count_match(self):
            return None
        rt.record("activated", self, "stream:sink", mode=self.mode, batch=self.at_batch)
        after = self.mode != "batch_failure"
        cls = SimulatedIOError if after else SimulatedInterruption
        return CallEffect(error=cls(f"micro-batch {self.at_batch} failed ({self.mode})"), after=after)

    def change_input(self, rt: FaultRuntime, batches: list[list[Any]]) -> list[list[Any]]:
        if self.mode not in _INPUT or not rt.active(self):
            return batches

        def hit(b: int, i: int) -> bool:
            return unit_hash(self.seed, b, i) < self.fraction

        n = sum(hit(b, i) for b, rows in enumerate(batches) for i in range(len(rows)))
        if self.mode == "input_spike":
            out, n = [[e for rows in batches for e in rows]], sum(map(len, batches))
        elif self.mode == "out_of_order":
            flat = [(unit_hash(self.seed, b, i, "order"), e) for b, rows in enumerate(batches) for i, e in enumerate(rows)]
            order = [e for _, e in sorted(flat, key=lambda t: t[0])]
            out, n = [], len(order)
            for rows in batches:
                out.append(order[: len(rows)])
                order = order[len(rows) :]
        elif self.mode == "duplicate_events":
            out = [[x for i, e in enumerate(rows) for x in ([e, e] if hit(b, i) else [e])] for b, rows in enumerate(batches)]
        elif self.mode == "missing_events":
            out = [[e for i, e in enumerate(rows) if not hit(b, i)] for b, rows in enumerate(batches)]
        else:
            out = [["{broken" if hit(b, i) else e for i, e in enumerate(rows)] for b, rows in enumerate(batches)]
        if n:
            rt.record("activated", self, "stream:input", mode=self.mode, rows=n)
        return out


Sink = Callable[[Any, int, Path], None]


def idempotent_sink(df: Any, batch_id: int, path: Path) -> None:
    """Overwrite one directory per batch: a repeated batch replaces itself."""
    df.write.mode("overwrite").parquet(str(path / f"batch={batch_id}"))


def append_sink(df: Any, batch_id: int, path: Path) -> None:
    """Append without looking at the batch identifier: a repeated batch is stored twice."""
    df.write.parquet(str(path / f"part={uuid.uuid4().hex}"))


def streaming_workload(
    query: Callable[[Any], Any], batches: Batches, schema: str, *, sink: Sink = idempotent_sink, output_mode: str = "append",
    read_options: dict[str, str] | None = None,
) -> Callable[[ChaosContext], Any]:  # fmt: skip
    """Turn a streaming transformation into a workload for an :class:`Experiment`.

    ``query`` maps the input streaming DataFrame to the output streaming DataFrame. Each entry of ``batches`` becomes
    one JSON file and one micro-batch. A restart continues from the checkpoint of the interrupted attempt.
    """
    if not batches or not any(batches):
        raise ConfigurationError("a streaming experiment needs at least one batch of events")

    def workload(ctx: ChaosContext) -> Any:
        spark, rt = ctx.spark, ctx._rt
        root = ctx.artifacts / "stream"
        source, checkpoint, target = root / "source", root / "checkpoint", root / "sink"
        for d in (source, target):
            d.mkdir(parents=True, exist_ok=True)
        faults = [f for f in ctx._faults if isinstance(f, StreamFault)]
        events: list[list[Any]] = [list(b) for b in batches]
        for f in faults:
            events = f.change_input(rt, events)
        held = len(events)
        for f in faults:
            if f.mode == "source_interruption" and rt.active(f):
                held = min(held, f.at_batch)
        _write(source, events, 0, held)

        def write_batch(df: Any, batch_id: int) -> None:
            ctx.call("stream:sink", sink, df, batch_id, target, operation=f"batch-{batch_id}")

        def run_available() -> list[Any]:
            stream = spark.readStream.schema(schema).options(**(read_options or {})).option("maxFilesPerTrigger", 1)
            writer = query(stream.json(str(source))).writeStream.foreachBatch(write_batch).outputMode(output_mode)
            q = writer.option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start()
            try:
                while not q.awaitTermination(0.2):
                    ctx.check_abort()
            finally:
                if q.isActive:
                    q.stop()
            return list(q.recentProgress)

        try:
            progress = run_available() if held else []
            if held < len(events):
                fault = next(f for f in faults if f.mode == "source_interruption")
                rt.record("activated", fault, "stream:input", mode=fault.mode, held_batches=len(events) - held)
                ctx.sleep(fault.delay_seconds)
                _write(source, events, held, len(events))
                progress += run_available()
                rt.record("recovered", fault, "stream:input")
        except Exception:
            if any(f.mode == "checkpoint_loss" for f in faults):
                shutil.rmtree(checkpoint, ignore_errors=True)
            raise
        rows = [p for p in progress if p["numInputRows"]]
        ctx.metric("stream_batches", len(rows))
        ctx.metric("stream_input_rows", sum(p["numInputRows"] for p in rows))
        seconds = [p["durationMs"].get("triggerExecution", 0) / 1000 for p in rows]
        ctx.metric("stream_max_batch_seconds", max(seconds, default=0))
        if sum(seconds):
            ctx.metric("stream_rows_per_second", sum(p["numInputRows"] for p in rows) / sum(seconds))
        dirs = [str(d) for d in sorted(target.iterdir()) if d.is_dir()]
        return spark.read.parquet(*dirs)

    return workload


def _write(source: Path, events: list[list[Any]], start: int, stop: int) -> None:
    """Write the files in order. Files of an interrupted attempt are kept, so a restart sees the same input."""
    for i in range(start, stop):
        path = source / f"batch-{i:05d}.json"
        if not path.exists():
            tmp = path.with_name(f".{path.name}.tmp")
            tmp.write_text(
                "\n".join(e if isinstance(e, str) else json.dumps(e, default=str) for e in events[i]), encoding="utf-8"
            )
            os.utime(tmp, (1_700_000_000 + i, 1_700_000_000 + i))  # the file source orders by modification time
            os.replace(tmp, path)


_EXACT = SteadyState(recovers=True, output_equivalent=True)
SCENARIOS: dict[str, tuple[StreamFault, SteadyState]] = {
    "query_restart": (StreamFault(mode="batch_failure"), _EXACT),
    "sink_failure_after_write": (StreamFault(mode="sink_failure_after_write"), _EXACT),
    "checkpoint_loss": (StreamFault(mode="checkpoint_loss"), _EXACT),
    "source_interruption": (StreamFault(mode="source_interruption"), SteadyState(job_completes=True, output_equivalent=True)),
    "duplicate_events": (StreamFault(mode="duplicate_events"), SteadyState(job_completes=True, output_equivalent=True)),
    "out_of_order": (StreamFault(mode="out_of_order"), SteadyState(job_completes=True, output_equivalent=True)),
    "malformed_events": (StreamFault(mode="malformed_events"), SteadyState(job_completes=True)),
    "input_spike": (StreamFault(mode="input_spike"), SteadyState(job_completes=True, output_equivalent=True)),
}


class StreamingChaos:
    """Shortcut for the common streaming scenarios. For full control, use :func:`streaming_workload` directly."""

    def __init__(self, chaos: SparkChaos) -> None:
        self.chaos = chaos

    @staticmethod
    def scenarios() -> list[str]:
        return sorted(SCENARIOS)

    def experiment(
        self, query_factory: Callable[[Any], Any], scenario: str, batches: Batches, schema: str,
        hypothesis: SteadyState | None = None, **options: Any,
    ) -> Experiment:  # fmt: skip
        if scenario not in SCENARIOS:
            raise ConfigurationError(f"unknown streaming scenario {scenario!r}; available: {', '.join(self.scenarios())}")
        fault, expected = SCENARIOS[scenario]
        hyp = hypothesis or expected
        return Experiment(
            f"streaming-{scenario.replace('_', '-')}", streaming_workload(query_factory, batches, schema, **options), fault, hyp,
            restart=RestartPolicy(max_restarts=1 if hyp.recovers else 0),
        )  # fmt: skip

    def test(
        self, query_factory: Callable[[Any], Any], scenario: str, batches: Batches, schema: str,
        hypothesis: SteadyState | None = None, *, approved: bool = False, **options: Any,
    ) -> ExperimentResult:  # fmt: skip
        return self.chaos.run(self.experiment(query_factory, scenario, batches, schema, hypothesis, **options), approved=approved)
