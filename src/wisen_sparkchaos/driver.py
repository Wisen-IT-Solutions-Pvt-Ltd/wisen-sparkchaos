"""Real driver interruption: the pipeline runs in a child process that this package starts and may end."""

from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from pydantic import Field

from .exceptions import ChaosError, SimulatedInterruption
from .faults.base import Fault, register_fault
from .models import FaultCategory, ResilienceCategory
from .safety import Environment, SafetyPolicy
from .security import contained

if TYPE_CHECKING:
    from .runtime import ChaosContext

ARTIFACTS_ENV = "SPARKCHAOS_ARTIFACTS"


@register_fault
class DriverKill(Fault):
    """End the supervised driver process as soon as it creates the file ``marker`` in its artifact directory.

    Works only with :func:`driver_workload`. The process gets no chance to clean up, like after an out-of-memory
    kill. Only the child process that the experiment started, and its descendants, can be ended.
    """

    type: ClassVar[str] = "driver_kill"
    category: ClassVar[FaultCategory] = FaultCategory.ENVIRONMENT
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = (ResilienceCategory.DRIVER, ResilienceCategory.DISASTER)
    mechanism: ClassVar[str] = "the supervised child process tree is killed"
    fidelity: ClassVar[str] = "a real process death; the resource manager's restart is played by the experiment"
    cleanup: ClassVar[str] = "the process tree is confirmed to be gone"
    reversible: ClassVar[bool] = False

    marker: str = Field(min_length=1, max_length=200)

    def targets(self) -> list[str]:
        return ["process:supervised-driver"]

    def _impact(self) -> dict[str, Any]:
        return {"processes": 1}

    def preconditions(self, env: Environment, policy: SafetyPolicy) -> list[tuple[str, bool, str]]:
        try:
            import psutil  # noqa: F401
        except ImportError:
            return [("process-tree", False, "ending a process tree safely needs psutil (extra: pressure)")]
        return [("process-tree", True, "the child process tree can be identified")]


def process_tree(pid: int) -> list[Any]:
    import psutil

    try:
        parent = psutil.Process(pid)
        return [*parent.children(recursive=True), parent]
    except psutil.NoSuchProcess:
        return []


def end_processes(procs: list[Any]) -> bool:
    import psutil

    for p in procs:
        try:
            p.kill()
        except psutil.NoSuchProcess:
            continue
    _, alive = psutil.wait_procs(procs, timeout=10)
    return not alive


def driver_workload(
    command: Sequence[str], result: Callable[[Path], Any], *, cwd: str | Path | None = None, env: dict[str, str] | None = None
) -> Callable[[ChaosContext], Any]:
    """Run ``command`` as the pipeline and return ``result(artifacts)`` once it exits with code 0.

    The command finds its directory in the environment variable ``SPARKCHAOS_ARTIFACTS``. The fault run and the
    restart share that directory, so the job can resume from what it saved there. Output goes to ``driver.log``.
    """
    argv = [str(c) for c in command]

    def workload(ctx: ChaosContext) -> Any:
        rt = ctx._rt
        log = ctx.artifacts / "driver.log"
        faults = [f for f in ctx._faults if isinstance(f, DriverKill)]
        with open(log, "ab") as out:
            proc = subprocess.Popen(  # noqa: S603 - the command comes from the calling program, never from a file
                argv, cwd=cwd, env={**os.environ, **(env or {}), ARTIFACTS_ENV: str(ctx.artifacts)},
                stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
            )  # fmt: skip
            action = rt.journal(
                "stop_process", f"driver:{ctx.role}", {"pids": [proc.pid], "script": argv[-1], "started": time.time()}
            )
            try:
                while proc.poll() is None:
                    ctx.sleep(0.05)
                    for f in faults:
                        if rt.active(f) and contained(ctx.artifacts, f.marker).exists():
                            tree = process_tree(proc.pid)
                            rt.record("activated", f, "process:supervised-driver", processes=len(tree))
                            end_processes(tree)
                            proc.wait(10)
                            raise SimulatedInterruption("the driver process was killed")
            finally:
                gone = proc.poll() is not None or _stop(proc)
                action.done, action.verified = True, gone
                rt._save_action(action)
        if proc.returncode:
            tail = log.read_bytes()[-1500:].decode("utf-8", "replace")
            raise RuntimeError(f"the driver exited with code {proc.returncode}: {tail}")
        return result(ctx.artifacts)

    return workload


def _stop(proc: subprocess.Popen[bytes]) -> bool:
    try:
        tree = process_tree(proc.pid)
    except ImportError:
        proc.kill()
        proc.wait(10)
        return True
    ok = end_processes(tree)
    try:
        proc.wait(10)
    except subprocess.TimeoutExpired as exc:
        raise ChaosError(f"process {proc.pid} did not stop") from exc
    return ok
