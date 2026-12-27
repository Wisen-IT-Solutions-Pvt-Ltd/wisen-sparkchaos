"""Application-level faults at instrumented call sites: ``ctx.call``, ``ctx.boundary`` and ``ctx.require``."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple

from pydantic import Field

from .. import exceptions as exc
from ..exceptions import ConfigurationError
from ..models import FaultCategory, ResilienceCategory
from .base import CallEffect, Fault, register_fault

if TYPE_CHECKING:
    from ..runtime import FaultRuntime

R = ResilienceCategory


class Mode(NamedTuple):
    """How one mode behaves: the exception, whether it comes after the call ran, and whether retrying is futile."""

    error: Callable[[str], BaseException] | None = None
    after: bool = False
    permanent: bool = False
    replace: Callable[[Any], Any] | None = None


def _status(code: int, text: str) -> Callable[[str], BaseException]:
    return lambda target: exc.SimulatedServiceError(f"{target}: HTTP {code} {text}", code)


def _err(cls: type[exc.SimulatedFault], text: str) -> Callable[[str], BaseException]:
    return lambda target: cls(f"{target}: {text}")


_EXCEPTIONS: dict[str, Callable[[str], BaseException]] = {}


def register_exception(name: str, factory: Callable[[str], BaseException]) -> None:
    """Make a client library's own exception available to definitions as ``raises: <name>``.

    ``factory`` receives the target name. Example: ``register_exception("connect", httpx.ConnectError)``.
    """
    _EXCEPTIONS[name] = factory


class _CallFault(Fault):
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    fidelity: ClassVar[str] = "the call site sees a real exception or delay; no network, disk or service is touched"
    modes: ClassVar[dict[str, Mode]] = {}
    operations: ClassVar[tuple[str, ...]] = ("call",)

    target: str = Field(min_length=1, max_length=200)
    failures: int = Field(1, ge=1, le=10_000, description="How many matching calls are affected")
    skip_calls: int = Field(0, ge=0, description="Matching calls that pass before the first affected one")
    latency_seconds: float = Field(1.0, ge=0, le=300)
    raises: str | None = Field(None, description="Name of an exception registered with register_exception()")

    def targets(self) -> list[str]:
        return [f"call:{self.target}"]

    def _impact(self) -> dict[str, Any]:
        return {"services": 1}

    def _matches(self, target: str, operation: str) -> bool:
        return target == self.target and operation in self.operations

    def on_call(self, rt: FaultRuntime, target: str, operation: str) -> CallEffect | None:
        if not self._matches(target, operation) or not rt.active(self):
            return None
        index = rt.count_match(self)
        if not self.skip_calls <= index < self.skip_calls + self.failures:
            return None
        name = str(getattr(self, "mode", ""))
        mode = self.modes[name]
        rt.record("activated", self, f"call:{target}", mode=name, operation=operation, call=index)
        if name == "latency":
            return CallEffect(delay=self.latency_seconds)
        error = mode.error(target) if mode.error else None
        if error is not None and self.raises is not None:
            if self.raises not in _EXCEPTIONS:
                raise ConfigurationError(f"exception {self.raises!r} is not registered (register_exception)")
            custom = _EXCEPTIONS[self.raises](f"{exc.MARKER} {target}: {name}")
            custom.__cause__ = error
            error = custom
        delay = self.latency_seconds if name == "timeout" else 0
        return CallEffect(delay=delay, error=error, after=mode.after, replace=mode.replace, permanent=mode.permanent)


@register_fault
class ServiceFault(_CallFault):
    """An API, database, catalog or broker misbehaves at ``ctx.call(target, fn, ...)``.

    ``response_lost`` runs the call and then raises a timeout: the server did the work, the client does not know.
    That is the case that exposes non-idempotent retries.
    """

    type: ClassVar[str] = "service"
    resilience: ClassVar[tuple[R, ...]] = (R.DEPENDENCY, R.NETWORK)
    mechanism: ClassVar[str] = "ctx.call raises, delays or alters the result of the wrapped function"
    modes: ClassVar[dict[str, Mode]] = {
        "unavailable": Mode(_err(exc.SimulatedServiceError, "service unavailable")),
        "timeout": Mode(_err(exc.SimulatedTimeout, "timed out")),
        "connection_reset": Mode(_err(exc.SimulatedConnectionReset, "connection reset by peer")),
        "rate_limited": Mode(_status(429, "Too Many Requests")),
        "server_error": Mode(_status(503, "Service Unavailable")),
        "auth_failure": Mode(_status(401, "Unauthorized"), permanent=True),
        "bad_request": Mode(_status(400, "Bad Request"), permanent=True),
        "response_lost": Mode(_err(exc.SimulatedTimeout, "response lost after the request was processed"), after=True),
        "malformed_response": Mode(replace=lambda _: "<html>502 Bad Gateway"),
        "empty_response": Mode(replace=lambda _: None),
        "latency": Mode(),
    }
    mode: Literal[
        "unavailable", "timeout", "connection_reset", "rate_limited", "server_error", "auth_failure", "bad_request",
        "response_lost", "malformed_response", "empty_response", "latency",
    ] = "unavailable"  # fmt: skip

    def categories(self) -> tuple[R, ...]:
        if self.mode == "response_lost":
            return (R.DEPENDENCY, R.IDEMPOTENCY)
        network = self.mode in ("unavailable", "timeout", "connection_reset", "latency")
        return self.resilience if network else (R.DEPENDENCY,)


@register_fault
class StorageFault(_CallFault):
    """A read or write fails at ``ctx.call(target, fn, operation="read"|"write")``.

    ``interrupted_write`` performs the write and then raises, so the output exists but the job believes it failed.
    """

    type: ClassVar[str] = "storage"
    resilience: ClassVar[tuple[R, ...]] = (R.STORAGE,)
    mechanism: ClassVar[str] = "ctx.call raises the built-in OSError family around the wrapped read or write"
    operations: ClassVar[tuple[str, ...]] = ("call", "read", "write")
    limitations: ClassVar[tuple[str, ...]] = ("applies to instrumented calls on the driver, not to Spark's own file I/O",)
    modes: ClassVar[dict[str, Mode]] = {
        "not_found": Mode(_err(exc.SimulatedNotFound, "no such file or object"), permanent=True),
        "permission_denied": Mode(_err(exc.SimulatedPermissionDenied, "access denied"), permanent=True),
        "io_error": Mode(_err(exc.SimulatedIOError, "temporary I/O error")),
        "disk_full": Mode(_err(exc.SimulatedDiskFull, "no space left on device")),
        "interrupted_write": Mode(_err(exc.SimulatedIOError, "connection lost after the write"), after=True),
        "latency": Mode(),
    }
    mode: Literal["not_found", "permission_denied", "io_error", "disk_full", "interrupted_write", "latency"] = "io_error"

    def categories(self) -> tuple[R, ...]:
        return (R.STORAGE, R.IDEMPOTENCY) if self.mode == "interrupted_write" else (R.STORAGE,)


@register_fault
class DependencyFault(_CallFault):
    """``ctx.require("module")`` fails as if the package were missing or the wrong version."""

    type: ClassVar[str] = "dependency"
    resilience: ClassVar[tuple[R, ...]] = (R.DEPENDENCY,)
    mechanism: ClassVar[str] = "ctx.require raises ImportError; the active environment is not changed"
    operations: ClassVar[tuple[str, ...]] = ("import",)
    modes: ClassVar[dict[str, Mode]] = {
        "missing": Mode(_err(exc.SimulatedImportError, "No module named (simulated)"), permanent=True),
        "incompatible": Mode(_err(exc.SimulatedImportError, "incompatible version (simulated)"), permanent=True),
    }
    mode: Literal["missing", "incompatible"] = "missing"


@register_fault
class InterruptionFault(_CallFault):
    """The pipeline stops at ``ctx.boundary(target)``: a simulated driver, stage or allocation failure."""

    type: ClassVar[str] = "interruption"
    resilience: ClassVar[tuple[R, ...]] = (R.DRIVER,)
    mechanism: ClassVar[str] = "an exception is raised at a named boundary in the driver program"
    fidelity: ClassVar[str] = "the driver process stays alive; use DriverSupervisor to end a real process"
    operations: ClassVar[tuple[str, ...]] = ("boundary",)
    modes: ClassVar[dict[str, Mode]] = {
        "driver_interruption": Mode(_err(exc.SimulatedInterruption, "driver interrupted")),
        "stage_interruption": Mode(_err(exc.SimulatedInterruption, "stage dependency interrupted")),
        "memory_error": Mode(_err(exc.SimulatedMemoryError, "allocation failed")),
        "latency": Mode(),
    }
    mode: Literal["driver_interruption", "stage_interruption", "memory_error", "latency"] = "driver_interruption"

    def targets(self) -> list[str]:
        return [f"boundary:{self.target}"]

    def _impact(self) -> dict[str, Any]:
        return {}

    def categories(self) -> tuple[R, ...]:
        return {"stage_interruption": (R.STAGE,), "memory_error": (R.MEMORY,), "latency": (R.CPU,)}.get(self.mode, (R.DRIVER,))


@register_fault
class CheckpointFault(Fault):
    """Damage a recovery artifact of this run, then interrupt the pipeline at a boundary.

    The recovery run therefore starts with an artifact that is missing, truncated or lacks its completion
    marker. Only files below ``ctx.artifacts`` can be named, so no other checkpoint can be reached.
    """

    type: ClassVar[str] = "checkpoint"
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    resilience: ClassVar[tuple[R, ...]] = (R.CHECKPOINT,)
    mechanism: ClassVar[str] = "files in the run's own artifact directory are deleted or truncated"
    fidelity: ClassVar[str] = "real file damage on a disposable copy"
    side_effects: ClassVar[str] = "destroys the named artifact of this run"
    cleanup: ClassVar[str] = "the run directory is removed"
    reversible: ClassVar[bool] = False

    artifact: str = Field(min_length=1, max_length=200)
    boundary: str = Field(min_length=1, max_length=200)
    mode: Literal["intact", "missing", "truncated", "incomplete"] = "missing"

    def targets(self) -> list[str]:
        return [f"artifact:{self.artifact}"]

    def on_call(self, rt: FaultRuntime, target: str, operation: str) -> CallEffect | None:
        if operation != "boundary" or target != self.boundary or not rt.active(self) or rt.count_match(self):
            return None
        changed = rt.damage_artifact(self.artifact, self.mode)
        rt.record("activated", self, f"artifact:{self.artifact}", mode=self.mode, files=changed)
        return CallEffect(error=exc.SimulatedInterruption(f"{target}: interrupted, artifact {self.artifact} {self.mode}"))
