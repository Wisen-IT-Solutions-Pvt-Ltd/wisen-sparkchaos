"""Faults that run inside Spark tasks: failed attempts, crashed Python workers, delays and UDF errors."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import Field

from ..models import FaultCategory, ResilienceCategory
from ..safety import Environment, SafetyPolicy
from .base import Fault, register_fault

if TYPE_CHECKING:
    from ..runtime import FaultRuntime

R = ResilienceCategory


def pass_through(df: Any, guard: Callable[..., Any]) -> Any:
    """Route ``df`` through ``guard`` without changing rows or schema."""
    try:
        import pyarrow  # noqa: F401
    except ImportError:
        return df.sparkSession.createDataFrame(df.rdd.mapPartitions(guard), df.schema)
    return df.mapInArrow(guard, df.schema)


class _TaskFault(Fault):
    category: ClassVar[FaultCategory] = FaultCategory.SYNTHETIC
    dataset: str = Field("output", description="Name given to ctx.tasks(); 'output' is the DataFrame that is returned")
    partitions: tuple[int, ...] = Field((0,), min_length=1)
    max_failures: int = Field(1, ge=1, le=100, description="Attempts of each selected task that fail")
    probability: float = Field(1.0, gt=0, le=1)
    limitations: ClassVar[tuple[str, ...]] = (
        "local[N] never retries a task: use local[N,M] to see Spark's retry",
        "every job that reads the instrumented dataset starts a new task set and meets the fault again",
        "worker events need a filesystem shared by driver and workers (local and local-cluster masters)",
    )

    def targets(self) -> list[str]:
        return [f"tasks:{self.dataset}/partition-{p}" for p in self.partitions]

    def _impact(self) -> dict[str, Any]:
        return {"partitions": len(set(self.partitions))}

    @property
    def handles_tasks(self) -> bool:
        return True

    def spec(self, rt: FaultRuntime, target: str) -> dict[str, Any]:
        raise NotImplementedError

    def _spec(self, rt: FaultRuntime, target: str, mode: str, action: str, delay: float = 0) -> dict[str, Any]:
        start, end = rt.window(self)
        return {
            "fault_id": self.id, "target": target, "partitions": sorted(set(self.partitions)), "seed": self.seed,
            "mode": mode, "action": action, "delay": delay, "max_failures": self.max_failures,
            "probability": self.probability, "ledger": str(rt.ledger_dir), "not_before": start, "deadline": end,
        }  # fmt: skip

    def on_tasks(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        if name != self.dataset:
            return df
        from .._worker import task_guard

        rt.note_instrumented(self)
        return pass_through(df, task_guard(self.spec(rt, f"tasks:{name}")))

    def without_fault(self, name: str, df: Any) -> Any:
        """The same step without the fault, so that its cost is part of the baseline and not an effect of the fault."""
        if name != self.dataset or not self.handles_tasks:
            return df
        from .._worker import inert_guard

        return pass_through(df, inert_guard)


@register_fault
class TaskFailure(_TaskFault):
    """Selected task attempts raise, hang for a while, or take their Python worker process down.

    ``transient`` fails the first ``max_failures`` attempts, ``persistent`` fails all of them, ``intermittent``
    fails each attempt with ``probability`` (seeded). ``kind="worker_crash"`` ends the Python worker process that
    runs the task, which Spark reports as a lost worker; the executor JVM is not touched.
    """

    type: ClassVar[str] = "task_failure"
    resilience: ClassVar[tuple[R, ...]] = (R.TASK_RETRY,)
    mechanism: ClassVar[str] = "a pass-through mapInArrow stage raises for selected partition attempts"
    fidelity: ClassVar[str] = "Spark handles real failed task attempts; the cause is synthetic"

    failure_mode: Literal["transient", "persistent", "intermittent"] = "transient"
    kind: Literal["exception", "worker_crash", "serialization", "delay"] = "exception"
    target_partition: int | None = Field(None, ge=0, description="Shorthand for a single entry in partitions")
    delay_seconds: float = Field(2.0, ge=0, le=300)

    def model_post_init(self, context: Any, /) -> None:
        if self.target_partition is not None:
            object.__setattr__(self, "partitions", (self.target_partition,))

    def spec(self, rt: FaultRuntime, target: str) -> dict[str, Any]:
        action = {"worker_crash": "crash"}.get(self.kind, self.kind)
        return self._spec(rt, target, self.failure_mode, action, self.delay_seconds)

    def categories(self) -> tuple[R, ...]:
        return (R.CPU,) if self.kind == "delay" else (R.TASK_RETRY,)


@register_fault
class ExecutorLoss(_TaskFault):
    """Loss of an executor.

    ``simulation`` fails the first attempt of ``target_count`` tasks with an executor-loss error. No executor is
    removed, so shuffle files and cached blocks survive, which a real loss would not allow.
    ``infrastructure`` really kills executors of a ``local-cluster`` session through its own SparkContext.
    """

    type: ClassVar[str] = "executor_loss"
    resilience: ClassVar[tuple[R, ...]] = (R.EXECUTOR,)
    mechanism: ClassVar[str] = "simulation: failed task attempts; infrastructure: SparkContext.killAndReplaceExecutor"
    fidelity: ClassVar[str] = "simulation covers task retry only; infrastructure removes a real executor process"
    withdraw_on_expiry: ClassVar[bool] = False
    side_effects: ClassVar[str] = "infrastructure mode loses the executor's cached blocks and shuffle files"
    cleanup: ClassVar[str] = "infrastructure: the replacement executor is awaited and verified"

    mode: Literal["simulation", "infrastructure"] = "simulation"
    target_count: int = Field(1, ge=1, le=10)

    def model_post_init(self, context: Any, /) -> None:
        if "partitions" not in self.model_fields_set:
            object.__setattr__(self, "partitions", tuple(range(self.target_count)))

    def fault_category(self) -> FaultCategory:
        return FaultCategory.INFRASTRUCTURE if self.mode == "infrastructure" else FaultCategory.SYNTHETIC

    @property
    def handles_tasks(self) -> bool:
        return self.mode == "simulation"

    def targets(self) -> list[str]:
        if self.mode == "simulation":
            return super().targets()
        return [f"executor:{i + 1}-of-session" for i in range(self.target_count)]

    def _impact(self) -> dict[str, Any]:
        if self.mode == "simulation":
            return {"partitions": len(self.partitions)}
        return {"executors": self.target_count}

    def preconditions(self, env: Environment, policy: SafetyPolicy) -> list[tuple[str, bool, str]]:
        if self.mode == "simulation":
            return []
        workers = env.local_cluster_workers
        return [
            ("owned-cluster", workers is not None, "real executor loss needs a local-cluster[...] session, which it owns"),
            ("survivor", (workers or 0) > self.target_count, "at least one executor stays alive"),
        ]

    def spec(self, rt: FaultRuntime, target: str) -> dict[str, Any]:
        return self._spec(rt, target, "transient", "executor_loss")

    def on_tasks(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        return super().on_tasks(rt, name, df) if self.mode == "simulation" else df

    def activate(self, rt: FaultRuntime) -> None:
        if self.mode == "infrastructure":
            rt.start_controller(self, rt.executor_controller(self.target_count))

    def withdraw(self, rt: FaultRuntime) -> bool:
        return rt.stop_controller(self) if self.mode == "infrastructure" else True


@register_fault
class UdfFault(_TaskFault):
    """A function wrapped with ``ctx.udf(name, fn)`` misbehaves on the workers.

    Works for row UDFs and for Series-based Pandas UDFs. ``null_result`` and ``wrong_type`` change every
    ``every``-th call; the other kinds act on the first call of the task attempt.
    """

    type: ClassVar[str] = "udf"
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    resilience: ClassVar[tuple[R, ...]] = (R.TASK_RETRY, R.DATA_QUALITY)
    mechanism: ClassVar[str] = "the registered Python function is wrapped before it is shipped to the workers"
    fidelity: ClassVar[str] = "a real exception or bad value inside the Python worker"

    udf: str = Field(min_length=1)
    kind: Literal["exception", "serialization", "worker_crash", "null_result", "wrong_type", "delay"] = "exception"
    failure_mode: Literal["transient", "persistent", "intermittent"] = "transient"
    every: int = Field(1, ge=1)
    delay_seconds: float = Field(2.0, ge=0, le=300)

    def targets(self) -> list[str]:
        return [f"udf:{self.udf}/partition-{p}" for p in self.partitions]

    @property
    def handles_tasks(self) -> bool:
        return False

    def categories(self) -> tuple[R, ...]:
        return (R.DATA_QUALITY,) if self.kind in ("null_result", "wrong_type") else (R.TASK_RETRY,)

    def on_tasks(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        return df

    def spec(self, rt: FaultRuntime, target: str) -> dict[str, Any]:
        action = {"worker_crash": "crash"}.get(self.kind, self.kind)
        return {**self._spec(rt, target, self.failure_mode, action, self.delay_seconds), "every": self.every}

    def on_udf(self, rt: FaultRuntime, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        if name != self.udf:
            return fn
        from .._worker import udf_guard

        rt.note_instrumented(self)
        return udf_guard(fn, self.spec(rt, f"udf:{name}"))
