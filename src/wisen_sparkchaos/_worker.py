"""Code that runs inside Spark's Python workers. Standard library only, so it stays cheap to import.

Events go to a ledger directory, one file per event. That directory must be visible to the workers,
which is true for ``local`` and ``local-cluster`` masters. When it is not, no event arrives and the
experiment is reported as inconclusive, never as passed.
"""

from __future__ import annotations

import functools
import hashlib
import json
import os
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from typing import Any

from .exceptions import SimulatedExecutorLoss, SimulatedSerializationError, SimulatedTaskError


def write_event(directory: str, event: dict[str, Any]) -> bool:
    event = {"time": time.time(), "pid": os.getpid(), **event}
    path = os.path.join(directory, f"{uuid.uuid4().hex}.json")
    try:
        with open(path + ".tmp", "w", encoding="utf-8") as fh:
            json.dump(event, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(path + ".tmp", path)
    except OSError:
        return False
    return True


def unit_hash(*parts: Any) -> float:
    """A repeatable pseudo-random number in [0, 1) derived from ``parts``."""
    digest = hashlib.sha256("|".join(map(str, parts)).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def should_fail(spec: dict[str, Any], partition: int, attempt: int, stage_attempt: int = 0) -> bool:
    if partition not in list(spec["partitions"]):
        return False
    mode = spec["mode"]
    if mode == "intermittent":
        return unit_hash(spec["seed"], partition, attempt, stage_attempt) < float(spec["probability"])
    if unit_hash(spec["seed"], partition) >= spec["probability"]:
        return False
    if mode == "persistent":
        return True
    # A stage retry starts attempt numbers at 0 again; a transient fault must not come back with it.
    return stage_attempt == 0 and attempt < int(spec["max_failures"])


def _identity() -> dict[str, int]:
    from pyspark import TaskContext

    tc = TaskContext.get()
    if tc is None:
        return {"partition": 0, "attempt": 0, "stage": -1, "stage_attempt": 0, "task_attempt": -1}
    stage_attempt = getattr(tc, "stageAttemptNumber", None)
    return {
        "partition": tc.partitionId(),
        "attempt": tc.attemptNumber(),
        "stage": tc.stageId(),
        "stage_attempt": stage_attempt() if callable(stage_attempt) else 0,
        "task_attempt": tc.taskAttemptId(),
    }


def _fail(spec: dict[str, Any], me: dict[str, int]) -> None:
    write_event(spec["ledger"], {"kind": "activated", "fault_id": spec["fault_id"], "target": spec["target"], **me})
    where = f"fault={spec['fault_id']} partition={me['partition']} attempt={me['attempt']}"
    action = spec["action"]
    if action == "crash":
        os._exit(17)  # ends this Python worker only; the ledger event above is already on disk
    if action == "delay":
        time.sleep(spec["delay"])
        return
    if action == "executor_loss":
        raise SimulatedExecutorLoss(f"simulated executor loss ({where})")
    if action == "serialization":
        raise SimulatedSerializationError(f"cannot serialize result ({where})")
    raise SimulatedTaskError(f"task failure ({where})")


def _in_window(spec: dict[str, Any]) -> bool:
    return bool(spec["not_before"] <= time.time() < spec["deadline"])


def _recovered(spec: dict[str, Any], me: dict[str, int]) -> bool:
    """This attempt succeeds although an earlier attempt of the same task was made to fail."""
    if spec["action"] == "delay" or me["attempt"] == 0:
        return False
    return should_fail(spec, me["partition"], me["attempt"] - 1, me["stage_attempt"])


def task_guard(spec: dict[str, Any]) -> Callable[[Iterable[Any]], Iterator[Any]]:
    """A pass-through for ``mapInArrow`` / ``mapPartitions`` that fails the selected task attempts."""

    def guard(rows: Iterable[Any]) -> Iterator[Any]:
        me = _identity()
        if _in_window(spec) and should_fail(spec, me["partition"], me["attempt"], me["stage_attempt"]):
            _fail(spec, me)
        yield from rows
        if _recovered(spec, me):
            write_event(spec["ledger"], {"kind": "recovered", "fault_id": spec["fault_id"], "target": spec["target"], **me})

    return guard


def inert_guard(rows: Iterable[Any]) -> Iterator[Any]:
    """The same pass-through without any fault, for baselines and restarts."""
    yield from rows


def udf_guard(fn: Callable[..., Any], spec: dict[str, Any]) -> Callable[..., Any]:
    """Wrap a UDF body. State is kept per task attempt because Spark reuses Python workers."""
    state: dict[str, Any] = {"task": None, "calls": 0}

    @functools.wraps(fn)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        me = _identity()
        if state["task"] != (key := (me["task_attempt"], me["stage"])):
            state.update(task=key, calls=0)
        state["calls"] += 1
        hit = _in_window(spec) and should_fail(spec, me["partition"], me["attempt"], me["stage_attempt"])
        if not hit:
            if state["calls"] == 1 and _recovered(spec, me):
                write_event(spec["ledger"], {"kind": "recovered", "fault_id": spec["fault_id"], "target": spec["target"], **me})
            return fn(*args, **kwargs)
        action = spec["action"]
        if action in ("null_result", "wrong_type"):
            if state["calls"] == 1:
                write_event(spec["ledger"], {"kind": "activated", "fault_id": spec["fault_id"], "target": spec["target"], **me})
            if (state["calls"] - 1) % spec["every"]:
                return fn(*args, **kwargs)
            return None if action == "null_result" else {"sparkchaos": "wrong type"}
        if state["calls"] == 1 or action != "delay":
            _fail(spec, me)
        return fn(*args, **kwargs)

    return wrapped
