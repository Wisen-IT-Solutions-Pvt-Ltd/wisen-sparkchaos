"""Everything that touches a SparkSession: identity, job groups, status metrics and output snapshots."""

from __future__ import annotations

import re
import time
from typing import Any

from .exceptions import UnsupportedError

REST_FIELDS = {
    "shuffle_read_bytes": "shuffleReadBytes",
    "shuffle_write_bytes": "shuffleWriteBytes",
    "memory_spill_bytes": "memoryBytesSpilled",
    "disk_spill_bytes": "diskBytesSpilled",
    "jvm_gc_ms": "jvmGcTime",
    "executor_run_ms": "executorRunTime",
}


def is_dataframe(obj: Any) -> bool:
    """True for classic and Connect DataFrames, without importing PySpark."""
    return any(c.__name__ == "DataFrame" and c.__module__.startswith("pyspark.sql") for c in type(obj).__mro__)


def context(spark: Any) -> Any:
    """The SparkContext, or a clear error on Spark Connect."""
    if type(spark).__module__.startswith("pyspark.sql.connect"):
        raise UnsupportedError(
            "Spark Connect sessions cannot run experiments: job groups and executor state are not available to the "
            "client. The data faults' .apply(df) methods do not need them."
        )
    return spark.sparkContext


def master(spark: Any) -> str:
    return str(context(spark).master)


def application_id(spark: Any) -> str:
    return str(context(spark).applicationId)


def task_max_failures(spark: Any) -> int:
    """How many attempts one task gets. ``local[N]`` never retries; ``local[N,M]`` allows M attempts."""
    m = re.match(r"^local\[[^,\]]+,\s*(\d+)\s*\]$", master(spark))
    if m:
        return int(m.group(1))
    if master(spark).startswith("local") and not master(spark).startswith("local-cluster"):
        return 1
    return int(context(spark).getConf().get("spark.task.maxFailures", "4"))


def set_group(spark: Any, group: str, description: str) -> None:
    context(spark).setJobGroup(group, description, interruptOnCancel=True)


def clear_group(spark: Any) -> None:
    sc = context(spark)
    for key in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
        sc.setLocalProperty(key, None)


def cancel_group(spark: Any, group: str) -> None:
    context(spark).cancelJobGroup(group)


def group_metrics(spark: Any, group: str, wait: float = 3.0) -> tuple[dict[str, float], list[dict[str, Any]]]:
    """Counters for the jobs of one group: status tracker first, REST API for byte counts when the UI runs.

    Listener events arrive asynchronously, so this polls briefly until no job is still marked running.
    """
    sc = context(spark)
    tracker = sc.statusTracker()
    end = time.monotonic() + wait
    while True:
        infos = [i for i in (tracker.getJobInfo(j) for j in sorted(tracker.getJobIdsForGroup(group))) if i]
        if all(i.status != "RUNNING" for i in infos) or time.monotonic() > end:
            break
        time.sleep(0.05)
    rest = _rest_stages(sc)
    totals: dict[str, float] = {"jobs": len(infos), "failed_jobs": 0, "tasks": 0, "failed_tasks": 0, "stage_retries": 0}
    jobs: list[dict[str, Any]] = []
    seen: set[int] = set()
    for info in infos:
        totals["failed_jobs"] += info.status == "FAILED"
        stages: list[dict[str, Any]] = []
        for sid in info.stageIds:
            stage = _stage(tracker, rest, sid)
            if stage is None:
                continue
            stages.append(stage)
            if sid in seen:
                continue
            seen.add(sid)
            totals["tasks"] += stage["tasks"]
            totals["failed_tasks"] += stage["failed_tasks"]
            totals["stage_retries"] += stage["attempts"] - 1
            for name in REST_FIELDS:
                if name in stage:
                    totals[name] = totals.get(name, 0) + stage[name]
        jobs.append({"job": info.jobId, "status": info.status, "stages": stages})
    return totals, jobs


def _stage(tracker: Any, rest: dict[int, list[dict[str, Any]]], sid: int) -> dict[str, Any] | None:
    attempts = [a for a in rest.get(sid, []) if a.get("status") != "SKIPPED"]
    if attempts:
        out: dict[str, Any] = {
            "stage": sid,
            "attempts": len(attempts),
            "tasks": max(a["numTasks"] for a in attempts),
            "failed_tasks": sum(a["numFailedTasks"] for a in attempts),
            "status": attempts[-1]["status"],
        }
        out.update({name: sum(a.get(key, 0) for a in attempts) for name, key in REST_FIELDS.items()})
        return out
    info = tracker.getStageInfo(sid)
    if info is None or (info.numCompletedTasks == 0 and info.numFailedTasks == 0 and info.numActiveTasks == 0):
        return None
    return {
        "stage": sid,
        "attempts": info.currentAttemptId + 1,
        "tasks": info.numTasks,
        "failed_tasks": info.numFailedTasks,
        "status": "unknown",
    }


def _rest_stages(sc: Any) -> dict[int, list[dict[str, Any]]]:
    url = sc.uiWebUrl
    if not url:
        return {}
    import httpx

    try:
        r = httpx.get(f"{url}/api/v1/applications/{sc.applicationId}/stages", timeout=3, trust_env=False)
        r.raise_for_status()
        data = r.json()
    except (httpx.HTTPError, ValueError):
        return {}
    out: dict[int, list[dict[str, Any]]] = {}
    for s in sorted(data, key=lambda s: (s["stageId"], s["attemptId"])):
        out.setdefault(s["stageId"], []).append(s)
    return out


class Snapshot:
    """A materialized DataFrame with its lineage cut.

    ``local_checkpoint`` keeps the rows in executor storage. It also gives the snapshot a new query plan,
    so a later run of the same workload cannot be answered from it (``df.cache()`` would do that).
    ``parquet`` writes to the run directory and survives the loss of an executor.
    """

    def __init__(self, df: Any, method: str, path: str) -> None:
        self.method = method
        self._rdd: Any = None
        if method == "parquet":
            df.write.mode("error").parquet(path)
            self.df = df.sparkSession.read.schema(df.schema).parquet(path)
        else:
            self.df = df.localCheckpoint(eager=True)
            try:
                self._rdd = self.df._jdf.queryExecution().logical().rdd()
            except Exception:  # noqa: BLE001 - private API: without it Spark's context cleaner frees the blocks
                self._rdd = None

    def release(self) -> bool:
        """Free the checkpoint blocks; True when Spark confirms that they are gone."""
        if self._rdd is None:
            return True
        rdd_id = self._rdd.id()
        self._rdd.unpersist(True)
        jsc = self.df.sparkSession.sparkContext._jsc
        return rdd_id not in set(jsc.getPersistentRDDs().keySet())


def persistent_rdd_count(spark: Any) -> int:
    return int(context(spark)._jsc.getPersistentRDDs().size())
