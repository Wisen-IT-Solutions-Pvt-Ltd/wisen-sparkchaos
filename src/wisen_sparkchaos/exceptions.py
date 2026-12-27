"""Exception hierarchy.

``ChaosError`` covers problems with an experiment itself. ``SimulatedFault`` covers failures that this
package injects on purpose; each one also derives from the built-in exception that real code would
see, so existing ``except ConnectionError`` handlers work unchanged.
"""

from __future__ import annotations

import errno

MARKER = "[sparkchaos-simulated]"


class ChaosError(Exception):
    """Base class for errors raised by the framework (never for injected faults)."""


class ConfigurationError(ChaosError):
    """An experiment, policy or configuration file is invalid."""


class SafetyViolation(ChaosError):
    """A mandatory safety check rejected the experiment."""


class ApprovalError(ChaosError):
    """The plan has no valid approval."""


class PlanError(ChaosError):
    """A plan is unknown, expired, altered or already used."""


class LifecycleError(ChaosError):
    """An illegal lifecycle transition was attempted."""


class ExperimentAborted(ChaosError):
    """The experiment was stopped by a user, a timeout or a safety threshold."""


class CleanupRequired(ChaosError):
    """An earlier experiment left cleanup actions open, so no new experiment may start."""


class UnsupportedError(ChaosError):
    """The requested capability is not available in this environment."""


class OptionalDependencyError(ChaosError):
    def __init__(self, feature: str, extra: str, package: str) -> None:
        super().__init__(f'{feature} needs the optional package {package!r}: pip install "wisen-sparkchaos[{extra}]"')


class ProviderError(ChaosError):
    """An AI provider call failed."""


class PluginError(ChaosError):
    """A plugin could not be loaded."""


class SimulatedFault(Exception):
    """Base class of every injected exception."""

    def __init__(self, message: str = "injected fault") -> None:
        super().__init__(f"{MARKER} {message}")
        self.fault_id: str | None = None


class SimulatedTaskError(SimulatedFault, RuntimeError):
    """A Spark task failed on purpose."""


class SimulatedExecutorLoss(SimulatedFault, RuntimeError):
    """Stands in for an executor loss. No executor was removed."""


class SimulatedInterruption(SimulatedFault, RuntimeError):
    """The pipeline was interrupted at a named boundary."""


class SimulatedServiceError(SimulatedFault, ConnectionError):
    """A service answered with an error status, or did not answer (``status_code`` is None)."""

    def __init__(self, message: str = "service error", status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SimulatedTimeout(SimulatedFault, TimeoutError):
    """A call timed out."""


class SimulatedConnectionReset(SimulatedFault, ConnectionResetError):
    """The peer reset the connection."""


class SimulatedNotFound(SimulatedFault, FileNotFoundError):
    """A file or object does not exist."""


class SimulatedPermissionDenied(SimulatedFault, PermissionError):
    """Access was denied."""


class SimulatedIOError(SimulatedFault, OSError):
    """A temporary I/O error."""


class SimulatedDiskFull(SimulatedFault, OSError):
    """No space left on device (``errno`` is ENOSPC)."""

    def __init__(self, message: str = "no space left on device") -> None:
        super().__init__(message)
        self.errno = errno.ENOSPC


class SimulatedMemoryError(SimulatedFault, MemoryError):
    """An allocation failed."""


class SimulatedImportError(SimulatedFault, ImportError):
    """A dependency could not be imported."""


class SimulatedSerializationError(SimulatedFault, TypeError):
    """An object could not be serialized."""


def is_simulated(error: BaseException | str) -> bool:
    """True when ``error`` (or its text, for errors that crossed the JVM) was injected by this package."""
    seen: set[int] = set()
    current: BaseException | None = error if isinstance(error, BaseException) else None
    while current is not None and id(current) not in seen:
        if isinstance(current, SimulatedFault):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return MARKER in str(error)
