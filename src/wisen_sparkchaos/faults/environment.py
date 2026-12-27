"""Environment faults: session settings, SQL objects, bounded resource pressure and network proxies."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import Field, field_validator

from ..models import FaultCategory, ResilienceCategory
from ..safety import Environment, SafetyPolicy
from .base import Fault, register_fault

if TYPE_CHECKING:
    from ..runtime import FaultRuntime

R = ResilienceCategory

SAFE_CONF = frozenset(
    {
        "spark.sql.shuffle.partitions",
        "spark.sql.autoBroadcastJoinThreshold",
        "spark.sql.adaptive.autoBroadcastJoinThreshold",
        "spark.sql.adaptive.enabled",
        "spark.sql.adaptive.skewJoin.enabled",
        "spark.sql.adaptive.coalescePartitions.enabled",
        "spark.sql.ansi.enabled",
        "spark.sql.files.maxPartitionBytes",
        "spark.sql.join.preferSortMergeJoin",
        "spark.sql.session.timeZone",
        "spark.sql.execution.arrow.maxRecordsPerBatch",
    }
)


@register_fault
class SparkConfFault(Fault):
    """Change runtime SQL settings for the fault run, for example to lose broadcast joins or parallelism.

    The original values are restored and read back afterwards. Only the settings in ``SAFE_CONF`` are accepted.
    """

    type: ClassVar[str] = "spark_conf"
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    resilience: ClassVar[tuple[R, ...]] = (R.SHUFFLE,)
    mechanism: ClassVar[str] = "spark.conf.set on allowlisted runtime SQL settings"
    fidelity: ClassVar[str] = "the session really runs with the changed settings; executors and memory are unchanged"
    side_effects: ClassVar[str] = "other queries in the same session see the settings while the fault is active"
    cleanup: ClassVar[str] = "previous values are restored and verified"

    settings: dict[str, str] = Field(min_length=1)

    @field_validator("settings", mode="before")
    @classmethod
    def _allowlisted(cls, value: Any) -> Any:
        if isinstance(value, dict):
            bad = sorted(set(map(str, value)) - SAFE_CONF)
            if bad:
                raise ValueError(f"settings not allowed: {', '.join(bad)}")
            return {str(k): str(v).lower() if isinstance(v, bool) else str(v) for k, v in value.items()}
        return value

    def targets(self) -> list[str]:
        return [f"conf:{k}" for k in sorted(self.settings)]

    def activate(self, rt: FaultRuntime) -> None:
        conf = rt.spark.conf
        before = {k: conf.get(k, None) for k in self.settings}
        rt.journal("restore_conf", self.id, {"before": before})
        for key, value in self.settings.items():
            conf.set(key, value)
        rt.record("activated", self, "session-conf", settings=self.settings, before=before)

    def withdraw(self, rt: FaultRuntime) -> bool:
        before = rt.journal_detail("restore_conf", self.id).get("before", {})
        return restore_conf(rt.spark, before)


def restore_conf(spark: Any, before: dict[str, str | None]) -> bool:
    for key, value in before.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)
    return all(spark.conf.get(k, None) == v for k, v in before.items() if v is not None)


@register_fault
class ViewFault(Fault):
    """A temporary view registered through ``ctx.view(name, df)`` is missing or empty."""

    type: ClassVar[str] = "sql_view"
    category: ClassVar[FaultCategory] = FaultCategory.SYNTHETIC
    resilience: ClassVar[tuple[R, ...]] = (R.DATA_QUALITY,)
    mechanism: ClassVar[str] = "the temporary view of the test run is not created, or is created without rows"
    fidelity: ClassVar[str] = "Spark raises its real TABLE_OR_VIEW_NOT_FOUND error; no catalog object is dropped"

    view: str = Field(min_length=1)
    mode: Literal["missing", "empty"] = "missing"

    def targets(self) -> list[str]:
        return [f"view:{self.view}"]


@register_fault
class ResourcePressure(Fault):
    """Bounded CPU, memory or disk pressure from a child process on the driver host.

    The process stops at its deadline and when the driver goes away, whichever comes first.
    """

    type: ClassVar[str] = "resource_pressure"
    category: ClassVar[FaultCategory] = FaultCategory.ENVIRONMENT
    resilience: ClassVar[tuple[R, ...]] = (R.CPU, R.MEMORY, R.STORAGE)
    mechanism: ClassVar[str] = "child processes with a hard deadline use CPU, hold memory or fill a file"
    fidelity: ClassVar[str] = "real contention on the local host; it does not reproduce container or executor limits"
    side_effects: ClassVar[str] = "other programs on this host may slow down while the fault is active"
    cleanup: ClassVar[str] = "processes are stopped, their exit is verified and the file is removed"

    resource: Literal["cpu", "memory", "disk"]
    workers: int = Field(1, ge=1, le=64, description="CPU processes")
    intensity: float = Field(0.8, gt=0, le=0.95, description="Share of one core that each CPU process uses")
    megabytes: int = Field(64, ge=1, le=65_536, description="Memory held or file size")
    duration_seconds: float = Field(30, gt=0, le=600)

    def targets(self) -> list[str]:
        return [f"host:{self.resource}"]

    def categories(self) -> tuple[R, ...]:
        return ({"cpu": R.CPU, "memory": R.MEMORY, "disk": R.STORAGE}[self.resource],)

    def _impact(self) -> dict[str, Any]:
        if self.resource == "cpu":
            return {"cpu_workers": self.workers, "processes": 0}
        return {"memory_mb" if self.resource == "memory" else "storage_mb": self.megabytes}

    def preconditions(self, env: Environment, policy: SafetyPolicy) -> list[tuple[str, bool, str]]:
        import os
        import shutil

        if self.resource == "cpu":
            cores = os.cpu_count() or 1
            return [("headroom", self.workers < cores, f"{self.workers} CPU workers leave a free core of {cores}")]
        if self.resource == "disk":
            free = shutil.disk_usage(".").free // 2**20
            return [("headroom", free > 10 * self.megabytes, f"{self.megabytes} MB is under a tenth of {free} MB free")]
        try:
            import psutil
        except ImportError:
            return [("measurable", False, "memory pressure needs psutil to measure headroom (extra: pressure)")]
        free = psutil.virtual_memory().available // 2**20
        return [("headroom", free > 4 * self.megabytes, f"{self.megabytes} MB is under a quarter of {free} MB available")]

    def activate(self, rt: FaultRuntime) -> None:
        amount = self.intensity if self.resource == "cpu" else float(self.megabytes)
        count = self.workers if self.resource == "cpu" else 1
        pids = rt.start_pressure(self, self.resource, self.duration_seconds, amount, count)
        rt.record("activated", self, f"host:{self.resource}", pids=pids, amount=amount)

    def withdraw(self, rt: FaultRuntime) -> bool:
        return rt.stop_pressure(self)


@register_fault
class NetworkFault(Fault):
    """Disturb one registered network endpoint through a proxy that the workload connects to.

    Register a :class:`~wisen_sparkchaos.proxy.ChaosProxy` or a Toxiproxy adapter with
    ``SparkChaos.register_endpoint(name, controller)``. Host networking rules are never changed.
    """

    type: ClassVar[str] = "network"
    category: ClassVar[FaultCategory] = FaultCategory.ENVIRONMENT
    resilience: ClassVar[tuple[R, ...]] = (R.NETWORK,)
    mechanism: ClassVar[str] = "a TCP proxy delays, drops, resets or throttles connections to one endpoint"
    fidelity: ClassVar[str] = "clients see real socket behaviour; only traffic through the proxy is affected"
    cleanup: ClassVar[str] = "the proxy returns to pass-through and its state is read back"

    endpoint: str = Field(min_length=1)
    mode: Literal["latency", "reset", "blackhole", "refuse", "bandwidth"] = "latency"
    latency_ms: int = Field(500, ge=0, le=60_000)
    bandwidth_kbps: int = Field(64, ge=1)

    def targets(self) -> list[str]:
        return [f"endpoint:{self.endpoint}"]

    def _impact(self) -> dict[str, Any]:
        return {"services": 1}

    def activate(self, rt: FaultRuntime) -> None:
        controller = rt.endpoint(self.endpoint)
        rt.journal("withdraw_fault", f"endpoint:{self.endpoint}", {})
        controller.apply(self.mode, latency_ms=self.latency_ms, bandwidth_kbps=self.bandwidth_kbps)
        rt.record("activated", self, f"endpoint:{self.endpoint}", mode=self.mode)

    def withdraw(self, rt: FaultRuntime) -> bool:
        controller = rt.endpoint(self.endpoint)
        controller.clear()
        return bool(controller.is_clear())
