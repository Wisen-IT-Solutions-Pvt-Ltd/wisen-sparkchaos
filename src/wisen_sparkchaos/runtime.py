"""The run-time side of an experiment: abort signal, fault runtime, watchdog and the workload context."""

from __future__ import annotations

import contextlib
import importlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ._worker import unit_hash
from .exceptions import (
    ConfigurationError,
    ExperimentAborted,
    UnsupportedError,
    is_simulated,
)
from .faults import Fault, ViewFault
from .models import CallAttempt, CleanupAction
from .security import contained
from .sparkio import is_dataframe
from .utils import new_id

MAX_EVENTS = 5000


class AbortSignal:
    """Set once, by the user, a timeout or a safety threshold. Every ``ctx`` call checks it."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self.reason = ""

    def set(self, reason: str) -> None:
        if not self._event.is_set():
            self.reason = reason
            self._event.set()

    @property
    def is_set(self) -> bool:
        return self._event.is_set()

    def check(self) -> None:
        if self._event.is_set():
            raise ExperimentAborted(self.reason)

    def sleep(self, seconds: float) -> None:
        if self._event.wait(max(0.0, seconds)):
            self.check()


class ExecutorController:
    """Kills executors of a ``local-cluster`` session and watches for their replacements."""

    def __init__(self, spark: Any, count: int, timeout: float = 60) -> None:
        self._jsc = spark.sparkContext._jsc.sc()
        self.count, self.timeout = count, timeout
        self.before: list[str] = []
        self.killed: list[str] = []
        self.replaced = threading.Event()

    def executors(self) -> list[str]:
        ids = self._jsc.getExecutorIds()
        return sorted(str(ids.apply(i)) for i in range(ids.size()))

    def start(self) -> list[str]:
        self.before = self.executors()
        if len(self.before) <= self.count:
            raise UnsupportedError(f"only {len(self.before)} executor(s) are registered; at least one must survive")
        for victim in self.before[: self.count]:
            if self._jsc.killAndReplaceExecutor(victim):
                self.killed.append(victim)
        return self.killed

    def wait_replaced(self) -> bool:
        end = time.monotonic() + self.timeout
        while time.monotonic() < end:
            now = self.executors()
            if len(now) >= len(self.before) and not set(self.killed) & set(now):
                self.replaced.set()
                return True
            time.sleep(0.1)
        return False


class FaultRuntime:
    """State shared by all faults of one experiment. Faults act only while the fault run is in progress."""

    def __init__(
        self,
        *,
        experiment_id: str,
        run_dir: Path,
        spark: Any,
        faults: list[Fault],
        signal: AbortSignal,
        save_action: Callable[[CleanupAction], None],
        endpoints: dict[str, Any] | None = None,
    ) -> None:
        self.experiment_id, self.run_dir, self.spark = experiment_id, run_dir, spark
        self.faults, self.signal, self._save_action = faults, signal, save_action
        self.endpoints = endpoints or {}
        self.ledger_dir = run_dir / "ledger"
        self.ledger_dir.mkdir(parents=True, exist_ok=True)
        self.actions: dict[tuple[str, str], CleanupAction] = {}
        self.artifacts: Path | None = None
        self.instrumented: set[str] = set()
        self.notes: list[str] = []
        self._events: list[dict[str, Any]] = []
        self._dropped = 0
        self._matches: Counter[str] = Counter()
        self._deferred: list[tuple[Fault, str, Callable[[], int | None]]] = []
        self._triggered: dict[str, float] = {}
        self._started: dict[str, float] = {}
        self._withdrawn: dict[str, bool] = {}
        self._processes: dict[str, list[subprocess.Popen[bytes]]] = {}
        self._controllers: dict[str, tuple[ExecutorController, threading.Thread]] = {}
        self._lock = threading.RLock()
        self._run_start: float | None = None

    # fault window ---------------------------------------------------------------------------------
    def begin(self) -> None:
        """Open the fault window and start the faults that act by themselves."""
        self._run_start = time.time()
        for fault in self.faults:
            if fault.schedule.trigger == "immediate" and fault.schedule.after_seconds == 0:
                self._activate(fault)

    def end(self) -> None:
        self._run_start = None

    def window(self, fault: Fault) -> tuple[float, float]:
        """Wall-clock interval in which ``fault`` may act (empty while a manual trigger is outstanding)."""
        never = 4e12
        if self._run_start is None:
            return never, never
        if fault.schedule.trigger == "manual":
            if fault.id not in self._triggered:
                return never, never
            start = self._triggered[fault.id]
        else:
            start = self._run_start
        start += fault.schedule.after_seconds
        return start, start + fault.duration_seconds

    def active(self, fault: Fault) -> bool:
        start, end = self.window(fault)
        return start <= time.time() < end and fault.id not in self._withdrawn

    def trigger(self, name: str) -> None:
        if self._run_start is None:
            return
        matches = [f for f in self.faults if name in (f.name, f.type, f.id)]
        if not matches:
            raise ConfigurationError(f"no fault named {name!r} in this experiment")
        for fault in matches:
            self._triggered.setdefault(fault.id, time.time())
            if fault.schedule.after_seconds == 0:
                self._activate(fault)

    def _activate(self, fault: Fault) -> None:
        with self._lock:
            if fault.id in self._started or fault.id in self._withdrawn:
                return
            self._started[fault.id] = time.time()
            fault.activate(self)

    def tick(self) -> None:
        """Called by the watchdog: start delayed faults and withdraw expired ones."""
        with self._lock:
            for fault in self.faults:
                if self.active(fault):
                    self._activate(fault)
                started = fault.id in self._started and fault.id not in self._withdrawn
                if started and fault.withdraw_on_expiry and time.time() >= self.window(fault)[1]:
                    self.withdraw(fault)

    def withdraw(self, fault: Fault) -> bool:
        """Withdraw once and remember whether it was verified. A failed attempt may be repeated."""
        with self._lock:
            if self._withdrawn.get(fault.id):
                return True
            ok = fault.withdraw(self) if fault.id in self._started else True
            self._withdrawn[fault.id] = ok
            if fault.id in self._started:
                self.record("withdrawn", fault, "fault", verified=ok)
                for action in self.actions.values():
                    if action.detail.get("fault") == fault.id:
                        action.done, action.verified = True, ok
                        self._save_action(action)
            return ok

    def withdraw_all(self) -> bool:
        return all([self.withdraw(f) for f in self.faults])

    # cleanup journal ------------------------------------------------------------------------------
    def journal(self, kind: str, target: str, detail: dict[str, Any], fault: Fault | None = None) -> CleanupAction:
        """Write down how to undo something *before* doing it, so another process can finish the job."""
        owner = fault.id if fault else next((f.id for f in self.faults if target in (f.id, *f.targets())), None)
        action = CleanupAction(
            id=new_id("act"), kind=kind, target=target, detail={**detail, **({"fault": owner} if owner else {})}
        )
        self.actions[(kind, target)] = action
        self._save_action(action)
        return action

    def journal_detail(self, kind: str, target: str) -> dict[str, Any]:
        action = self.actions.get((kind, target))
        return action.detail if action else {}

    # evidence -------------------------------------------------------------------------------------
    def record(self, kind: str, fault: Fault | None, target: str, **attributes: Any) -> None:
        with self._lock:
            if len(self._events) >= MAX_EVENTS:
                self._dropped += 1
                return
            self._events.append(
                {"kind": kind, "fault_id": fault.id if fault else None, "target": target, "time": time.time(), **attributes}
            )

    def note_instrumented(self, fault: Fault) -> None:
        self.instrumented.add(fault.id)

    def defer_activation(self, fault: Fault, target: str, count: Callable[[], int | None]) -> None:
        """Count affected rows after the timed run instead of inside it."""
        self._deferred.append((fault, target, count))

    def resolve_deferred(self) -> None:
        pending, self._deferred = self._deferred, []
        for fault, target, count in pending:
            try:
                rows = count()
            except Exception as exc:  # noqa: BLE001 - counting is evidence, not part of the workload
                self.notes.append(f"{fault.id}: affected rows could not be counted ({type(exc).__name__})")
                continue
            if rows == 0:
                self.notes.append(f"{fault.id}: no row of {target} was selected, so the fault had no effect")
            else:
                self.record("activated", fault, target, rows=rows)

    def events(self) -> list[dict[str, Any]]:
        """Driver and worker events in time order (worker times assume the same host clock)."""
        found = list(self._events)
        with contextlib.suppress(OSError):
            for i, entry in enumerate(os.scandir(self.ledger_dir)):
                if i >= MAX_EVENTS:
                    self._dropped += 1
                    break
                if entry.name.endswith(".json"):
                    with contextlib.suppress(OSError, ValueError):
                        found.append(json.loads(Path(entry.path).read_text(encoding="utf-8")))
        return sorted(found, key=lambda e: e["time"])

    @property
    def dropped(self) -> int:
        return self._dropped

    def count_match(self, fault: Fault) -> int:
        with self._lock:
            n = self._matches[fault.id]
            self._matches[fault.id] += 1
            return n

    # helpers for faults -----------------------------------------------------------------------------
    def endpoint(self, name: str) -> Any:
        if name not in self.endpoints:
            raise ConfigurationError(f"endpoint {name!r} is not registered; call SparkChaos.register_endpoint first")
        return self.endpoints[name]

    def damage_artifact(self, name: str, mode: str) -> int:
        """Delete, truncate or strip the completion marker of one artifact of this run."""
        if self.artifacts is None:
            raise ConfigurationError("this run has no artifact directory")
        target = contained(self.artifacts, name)
        if not target.exists():
            raise ConfigurationError(f"artifact {name!r} does not exist at this boundary, so it cannot be damaged")
        if mode == "intact":
            return 0
        files = [target] if target.is_file() else sorted(p for p in target.rglob("*") if p.is_file())
        if mode == "missing":
            if target.is_dir():
                shutil.rmtree(target)
            else:
                target.unlink()
            return len(files)
        if mode == "incomplete":
            files = [p for p in files if p.name in ("_SUCCESS", "_COMPLETE.json")]
            for p in files:
                p.unlink()
            return len(files)
        data = [p for p in files if not p.name.startswith(("_", "."))]
        for p in data:
            with open(p, "r+b") as fh:
                fh.truncate(p.stat().st_size // 2)
        return len(data)

    def start_pressure(self, fault: Fault, kind: str, seconds: float, amount: float, count: int) -> list[int]:
        script = str(Path(__file__).with_name("_pressure.py"))
        path = str(self.run_dir / f"pressure-{fault.id}.bin")
        journal = self.journal("stop_process", fault.id, {"pids": [], "script": script, "started": time.time()}, fault)
        procs = self._processes.setdefault(fault.id, [])
        for _ in range(count):
            p = subprocess.Popen(  # noqa: S603 - fixed interpreter and script, numeric arguments
                [sys.executable, script, kind, str(seconds), str(amount), path],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
            )
            procs.append(p)
            journal.detail["pids"].append(p.pid)
            self._save_action(journal)
        for p in procs:
            assert p.stdout is not None
            if p.stdout.readline().strip() != b"ready":
                raise UnsupportedError(f"{kind} pressure process could not start")
        return [p.pid for p in procs]

    def stop_pressure(self, fault: Fault) -> bool:
        for p in self._processes.get(fault.id, []):
            with contextlib.suppress(OSError):
                if p.stdin:
                    p.stdin.close()
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()
                with contextlib.suppress(subprocess.TimeoutExpired):
                    p.wait(5)
            if p.stdout:
                p.stdout.close()
        path = self.run_dir / f"pressure-{fault.id}.bin"
        path.unlink(missing_ok=True)
        return all(p.poll() is not None for p in self._processes.get(fault.id, [])) and not path.exists()

    def executor_controller(self, count: int) -> ExecutorController:
        return ExecutorController(self.spark, count)

    def start_controller(self, fault: Fault, controller: ExecutorController) -> None:
        self.journal("withdraw_fault", fault.targets()[0], {}, fault)
        killed = controller.start()
        if killed:
            self.record("activated", fault, f"executors:{','.join(killed)}", executors=killed, before=controller.before)

        def watch() -> None:
            if killed and controller.wait_replaced():
                self.record("recovered", fault, f"executors:{','.join(killed)}", executors=controller.executors())

        thread = threading.Thread(target=watch, name="sparkchaos-executor-watch", daemon=True)
        thread.start()
        self._controllers[fault.id] = (controller, thread)

    def stop_controller(self, fault: Fault) -> bool:
        entry = self._controllers.get(fault.id)
        if entry is None:
            return True
        controller, thread = entry
        thread.join(controller.timeout + 5)
        return controller.replaced.is_set() or not controller.killed


class Watchdog:
    """A thread that enforces the timeout, external aborts, fault expiry and the approved blast radius."""

    def __init__(
        self,
        signal: AbortSignal,
        *,
        deadline: float,
        abort_file: Path,
        tick: Callable[[], None],
        excess: Callable[[], str | None],
        on_abort: Callable[[], None],
        heartbeat: Callable[[], None],
        interval: float = 0.1,
    ) -> None:
        self._signal, self._deadline, self._abort_file = signal, deadline, abort_file
        self._tick, self._excess, self._on_abort, self._heartbeat = tick, excess, on_abort, heartbeat
        self._interval, self._stop = interval, threading.Event()
        self._thread = threading.Thread(target=self._run, name="sparkchaos-watchdog", daemon=True)

    def __enter__(self) -> Watchdog:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join(10)

    def _run(self) -> None:
        n = 0
        handled = False
        while not self._stop.wait(self._interval):
            n += 1
            try:
                if time.monotonic() > self._deadline:
                    self._signal.set("experiment timeout exceeded")
                elif self._abort_file.exists():
                    text = self._abort_file.read_text(encoding="utf-8", errors="replace")[:500]
                    self._signal.set(text or "abort requested")
                self._tick()
                if n % 5 == 0 and (reason := self._excess()):
                    self._signal.set(reason)
                if n % 20 == 0:
                    self._heartbeat()
            except Exception as exc:  # noqa: BLE001 - losing the monitor is itself a reason to stop
                self._signal.set(f"monitoring failed: {type(exc).__name__}: {exc}")
            if self._signal.is_set and (not handled or n % 10 == 0):
                handled = True  # repeated because a workload may submit new jobs after the first cancel
                with contextlib.suppress(Exception):
                    self._on_abort()


class ChaosContext:
    """Passed to the workload. Without an active fault every method simply does what its name says."""

    def __init__(self, rt: FaultRuntime, role: str, artifacts: Path, *, faulty: bool, seed: int = 42, scale: float = 1.0) -> None:
        self._rt, self._faulty = rt, faulty
        self.role, self.artifacts, self.seed, self.scale = role, artifacts, seed, scale
        artifacts.mkdir(parents=True, exist_ok=True)
        self.calls: list[CallAttempt] = []
        self.side_effects: Counter[str] = Counter()
        self.recovery_point: float | None = None
        self.checkpoints: dict[str, str] = {}
        self.metrics: dict[str, float] = {}
        self.views: list[str] = []
        self.tasks_used = False
        self._pending: dict[tuple[str, str], bool] = {}

    @property
    def spark(self) -> Any:
        if self._rt.spark is None:
            raise UnsupportedError("this SparkChaos was created without a SparkSession")
        return self._rt.spark

    @property
    def _faults(self) -> list[Fault]:
        return self._rt.faults if self._faulty else []

    def check_abort(self) -> None:
        """Call this in long loops so that an abort or timeout takes effect promptly."""
        self._rt.signal.check()

    def sleep(self, seconds: float) -> None:
        """Like ``time.sleep``, but interrupted by an abort."""
        self._rt.signal.sleep(seconds)

    def random(self, *parts: Any) -> float:
        """A number in [0, 1) that depends only on the experiment seed and ``parts``."""
        return unit_hash(self.seed, *parts)

    def trigger(self, fault: str) -> None:
        """Fire a fault whose schedule is ``manual``. Does nothing outside the fault run."""
        self.check_abort()
        if self._faulty:
            self._rt.trigger(fault)

    # data -----------------------------------------------------------------------------------------
    def source(self, name: str, df: Any) -> Any:
        """Declare an input. Data and schema faults for ``name`` apply here."""
        self.check_abort()
        for fault in self._faults:
            df = fault.on_source(self._rt, name, df)
        return df

    def tasks(self, df: Any, name: str = "output") -> Any:
        """Mark a DataFrame whose tasks may be made to fail."""
        self.check_abort()
        self.tasks_used = True
        for fault in self._rt.faults:
            df = fault.on_tasks(self._rt, name, df) if self._faulty else fault.without_fault(name, df)
        return df

    def udf(self, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap a function before passing it to ``udf`` or ``pandas_udf``."""
        for fault in self._faults:
            fn = fault.on_udf(self._rt, name, fn)
        return fn

    def view(self, name: str, df: Any) -> None:
        """Create a temporary view for this run. Refuses to replace a view that the workload did not create."""
        self.check_abort()
        if name not in self.views and self.spark.catalog.tableExists(name):
            raise ConfigurationError(f"a table or view named {name!r} already exists; choose a name used only by the test")
        for fault in self._faults:
            if isinstance(fault, ViewFault) and fault.view == name and self._rt.active(fault):
                self._rt.record("activated", fault, f"view:{name}", mode=fault.mode)
                if fault.mode == "missing":
                    return
                df = df.limit(0)
        df.createOrReplaceTempView(name)
        self.views.append(name)

    # calls ----------------------------------------------------------------------------------------
    def call(self, target: str, fn: Callable[..., Any], *args: Any, operation: str = "call", **kwargs: Any) -> Any:
        """Run ``fn(*args, **kwargs)`` as one attempt against the dependency ``target``."""
        self.check_abort()
        started, wall = time.monotonic(), time.time()
        effects = [e for f in self._faults if (e := f.on_call(self._rt, target, operation))]
        error: BaseException | None = None
        permanent = False
        try:
            for effect in effects:
                if effect.delay:
                    self.sleep(effect.delay)
                if effect.error is not None and not effect.after:
                    permanent = effect.permanent
                    raise effect.error
            value = fn(*args, **kwargs)
            for effect in effects:
                if effect.error is not None:
                    raise effect.error
                if effect.replace is not None:
                    value = effect.replace(value)
            return value
        except Exception as exc:
            error = exc
            raise
        finally:
            key = (target, operation)
            injected = error is not None and is_simulated(error)
            self.calls.append(
                CallAttempt(
                    target=target,
                    operation=operation,
                    role=self.role,
                    index=len(self.calls),
                    started=wall,
                    duration=time.monotonic() - started,
                    ok=error is None,
                    error_type=type(error).__name__ if error else None,
                    injected=injected,
                    permanent=permanent,
                )
            )
            if injected:
                self._pending[key] = True
            elif error is None and self._pending.pop(key, False) and self._faulty:
                fault = next((f for f in self._faults if f"call:{target}" in f.targets()), None)
                self._rt.record("recovered", fault, f"call:{target}", operation=operation)

    def boundary(self, name: str) -> None:
        """A named point where an interruption may be injected."""
        self.call(name, lambda: None, operation="boundary")

    def require(self, module: str) -> Any:
        """Import a dependency through the experiment, so that its absence can be simulated."""
        return self.call(module, importlib.import_module, module, operation="import")

    # recovery -------------------------------------------------------------------------------------
    def checkpoint(self, name: str, build: Callable[[], Any]) -> Any:
        """Reuse a complete artifact from the interrupted attempt, or build and publish it.

        DataFrames are stored as Parquet, other values as JSON. The completion marker is written last and lists
        file sizes, so missing, truncated and unfinished artifacts are detected and rebuilt.
        """
        self.check_abort()
        path = contained(self.artifacts, name)
        manifest = path / "_COMPLETE.json"
        try:
            meta = json.loads(manifest.read_text(encoding="utf-8"))
            sizes = {p: (path / p).stat().st_size for p in meta["files"]}
            if sizes == meta["files"]:
                self.checkpoints[name] = "reused"
                if meta["kind"] == "json":
                    return json.loads((path / "data" / "value.json").read_text(encoding="utf-8"))
                return self.spark.read.parquet(str(path / "data"))
            reason = "damaged"
        except (OSError, ValueError, KeyError):
            reason = "damaged" if path.exists() else "absent"
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True)
        value = build()
        if is_dataframe(value):
            kind = "parquet"
            value.write.parquet(str(path / "data"))
            value = self.spark.read.parquet(str(path / "data"))
        else:
            kind = "json"
            (path / "data").mkdir()
            (path / "data" / "value.json").write_text(json.dumps(value), encoding="utf-8")
        files = {str(p.relative_to(path)): p.stat().st_size for p in path.rglob("*") if p.is_file()}
        tmp = path / "_COMPLETE.tmp"
        tmp.write_text(json.dumps({"kind": kind, "files": files}), encoding="utf-8")
        os.replace(tmp, manifest)
        self.checkpoints[name] = "built" if reason == "absent" else "rebuilt"
        return value

    def side_effect(self, key: str, target: str = "default") -> None:
        """Report an external effect (a payment, an email). More reports than in the baseline are duplicates."""
        self.side_effects[f"{target}:{key}"] += 1

    def metric(self, name: str, value: float) -> None:
        """Report a number of your own. Hypotheses can use it as ``custom.<name>``."""
        self.metrics[name] = float(value)

    def record_recovery_point(self, epoch_seconds: float) -> None:
        """Report the timestamp of the newest data that was recovered. RPO is evaluated only from this."""
        self.recovery_point = float(epoch_seconds)


__all__ = ["AbortSignal", "ChaosContext", "ExecutorController", "FaultRuntime", "Watchdog"]
