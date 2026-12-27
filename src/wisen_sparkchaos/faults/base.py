"""The fault interface and the registry that turns definition files into faults."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import ConfigDict, Field, ValidationError

from ..exceptions import ConfigurationError
from ..models import FaultCategory, Model, ResilienceCategory
from ..safety import BlastRadius, Environment, SafetyPolicy
from ..utils import fingerprint

if TYPE_CHECKING:
    from ..runtime import FaultRuntime


class Schedule(Model):
    """When the fault becomes active, measured from the start of the fault run.

    ``manual`` waits for ``ctx.trigger(fault_name)``. Delivery is asynchronous, so a trigger bounds when a
    fault may start; it does not promise an exact instant.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)
    trigger: Literal["immediate", "manual"] = "immediate"
    after_seconds: float = Field(0, ge=0, le=3600)


class FaultDescriptor(Model):
    """What a fault does, needs and cannot do."""

    type: str
    category: FaultCategory
    mechanism: str
    fidelity: str
    resilience: list[ResilienceCategory]
    reversible: bool
    side_effects: str
    cleanup: str
    limitations: list[str]
    parameters: dict[str, Any]


class CallEffect:
    """What to do to one instrumented call."""

    def __init__(
        self,
        *,
        delay: float = 0,
        error: BaseException | None = None,
        after: bool = False,
        replace: Callable[[Any], Any] | None = None,
        permanent: bool = False,
    ) -> None:
        self.delay, self.error, self.after, self.replace, self.permanent = delay, error, after, replace, permanent


class Fault(Model):
    """Base class. Subclasses override only the hooks that apply to them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: ClassVar[str] = "fault"
    category: ClassVar[FaultCategory] = FaultCategory.SYNTHETIC
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = ()
    mechanism: ClassVar[str] = ""
    fidelity: ClassVar[str] = ""
    reversible: ClassVar[bool] = True
    side_effects: ClassVar[str] = "none outside the test run"
    cleanup: ClassVar[str] = "nothing to undo: the fault exists only inside the run"
    limitations: ClassVar[tuple[str, ...]] = ()
    withdraw_on_expiry: ClassVar[bool] = True

    name: str = Field("", max_length=100)
    duration_seconds: float = Field(60, gt=0, le=3600)
    schedule: Schedule = Schedule()
    seed: int = 42

    @property
    def id(self) -> str:
        return f"{self.name or self.type}-{fingerprint(self.definition())[:8]}"

    def definition(self) -> dict[str, Any]:
        return {"type": self.type, **self.model_dump(mode="json", exclude_defaults=True)}

    @classmethod
    def describe(cls) -> FaultDescriptor:
        schema = cls.model_json_schema()
        params = {
            k: {x: v[x] for x in ("type", "enum", "default", "minimum", "maximum") if x in v}
            for k, v in schema["properties"].items()
        }
        return FaultDescriptor(
            type=cls.type,
            category=cls.category,
            mechanism=cls.mechanism,
            fidelity=cls.fidelity,
            resilience=list(cls.resilience),
            reversible=cls.reversible,
            side_effects=cls.side_effects,
            cleanup=cls.cleanup,
            limitations=list(cls.limitations),
            parameters=params,
        )

    def categories(self) -> tuple[ResilienceCategory, ...]:
        return self.resilience

    def fault_category(self) -> FaultCategory:
        """The category of this instance; some faults have both a simulated and a real mode."""
        return self.category

    # planning -------------------------------------------------------------------------------------
    def impact(self) -> BlastRadius:
        return BlastRadius(concurrent_faults=1, duration_seconds=self.duration_seconds, **self._impact())

    def _impact(self) -> dict[str, Any]:
        return {}

    def targets(self) -> list[str]:
        return []

    def preconditions(self, env: Environment, policy: SafetyPolicy) -> list[tuple[str, bool, str]]:
        return []

    def conflict_keys(self) -> list[str]:
        return [f"{self.type}:{t}" for t in self.targets()]

    # runtime hooks --------------------------------------------------------------------------------
    def activate(self, rt: FaultRuntime) -> None:
        """Start an environment or infrastructure fault."""

    def withdraw(self, rt: FaultRuntime) -> bool:
        """Undo :meth:`activate`. Must be idempotent and return True only after verifying the result."""
        return True

    def on_source(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        return df

    def on_tasks(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        return df

    def without_fault(self, name: str, df: Any) -> Any:
        """What ``ctx.tasks`` does in runs without the fault. Override it if ``on_tasks`` adds a costly step."""
        return df

    def on_udf(self, rt: FaultRuntime, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        return fn

    def on_call(self, rt: FaultRuntime, target: str, operation: str) -> CallEffect | None:
        return None

    @property
    def handles_tasks(self) -> bool:
        return False


_REGISTRY: dict[str, type[Fault]] = {}


def register_fault(cls: type[Fault]) -> type[Fault]:
    """Class decorator that makes a fault available to YAML/JSON definitions by its ``type``."""
    existing = _REGISTRY.get(cls.type)
    if existing is not None and existing is not cls:
        raise ConfigurationError(f"fault type {cls.type!r} is already registered")
    _REGISTRY[cls.type] = cls
    return cls


def fault_types() -> dict[str, type[Fault]]:
    """All registered faults, including those that live next to their workload helpers."""
    from .. import driver, streaming  # noqa: F401 - imported for their registrations

    return dict(sorted(_REGISTRY.items()))


def build_fault(data: dict[str, Any]) -> Fault:
    if not isinstance(data, dict) or "type" not in data:
        raise ConfigurationError("a fault needs a 'type'")
    kind = data["type"]
    cls = fault_types().get(str(kind))
    if cls is None:
        raise ConfigurationError(f"unknown fault type {kind!r}; available: {', '.join(fault_types())}")
    try:
        return cls(**{k: v for k, v in data.items() if k != "type"})
    except (ValidationError, TypeError) as exc:
        raise ConfigurationError(f"invalid {kind} fault: {exc}") from exc
