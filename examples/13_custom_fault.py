"""A fault type of your own. The engine still checks its limits and compares observed with planned impact."""

from typing import Any, ClassVar

from _common import make_chaos
from wisen_sparkchaos import Experiment, Fault, SteadyState, register_fault
from wisen_sparkchaos.faults.base import CallEffect
from wisen_sparkchaos.models import FaultCategory, ResilienceCategory


@register_fault
class StaleResponse(Fault):
    """The service answers with an old value."""

    type: ClassVar[str] = "stale_response"
    category: ClassVar[FaultCategory] = FaultCategory.APPLICATION
    mechanism: ClassVar[str] = "ctx.call returns a fixed old value"
    fidelity: ClassVar[str] = "like a cache that is not refreshed"
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = (ResilienceCategory.DEPENDENCY,)
    target: str
    value: Any = None

    def targets(self) -> list[str]:
        return [f"call:{self.target}"]

    def _impact(self) -> dict[str, Any]:
        return {"services": 1}

    def on_call(self, rt, target, operation):
        if target != self.target or rt.count_match(self) > 1:
            return None
        rt.record("activated", self, f"call:{target}")
        return CallEffect(replace=lambda _: self.value)


def job(ctx):
    version = ctx.call("config-api", lambda: 7)
    if version < 7:
        raise ValueError("stale configuration rejected")
    return version


expect = SteadyState(fails_with="stale configuration")
result = make_chaos().run(Experiment("stale", job, StaleResponse(target="config-api", value=6), expect), approved=True)
result.summary()
result.assert_hypotheses_passed()
