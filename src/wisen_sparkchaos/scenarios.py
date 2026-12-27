"""The scenario catalog: tested templates that become experiments with one call."""

from __future__ import annotations

from importlib import resources
from typing import Any

from pydantic import Field

from .exceptions import ConfigurationError
from .experiment import Experiment, RestartPolicy, Workload
from .faults import build_fault, fault_types
from .hypotheses import SteadyState
from .models import Model
from .security import parse_document

CATEGORIES = ("compute", "resource", "data", "dependency", "streaming", "recovery")


class Scenario(Model):
    id: str
    title: str
    category: str
    purpose: str
    instrumentation: str = Field(description="What the workload must do for the fault to act")
    environment: str = "any local test session"
    permissions: list[str] = Field(default_factory=list, description="Safety settings that must be enabled")
    fault: dict[str, Any]
    hypothesis: dict[str, Any]
    restart: dict[str, Any] = Field(default_factory=dict)
    observations: str
    limitations: str = ""

    @property
    def mechanism(self) -> str:
        return fault_types()[self.fault["type"]].mechanism

    @property
    def cleanup(self) -> str:
        return fault_types()[self.fault["type"]].cleanup

    def experiment(self, workload: Workload | str, fault: dict[str, Any] | None = None, **options: Any) -> Experiment:
        """Build an experiment. ``fault`` overrides template parameters, usually the target names."""
        return Experiment(
            options.pop("name", self.id), workload, build_fault({**self.fault, **(fault or {})}),
            options.pop("hypothesis", None) or SteadyState(**self.hypothesis),
            restart=options.pop("restart", None) or RestartPolicy(**self.restart),
            description=options.pop("description", self.purpose), **options,
        )  # fmt: skip


def catalog() -> dict[str, Scenario]:
    out: dict[str, Scenario] = {}
    for category in CATEGORIES:
        text = (resources.files("wisen_sparkchaos") / "scenario_data" / f"{category}.yaml").read_text(encoding="utf-8")
        for sid, data in parse_document(text).items():
            out[sid] = Scenario(id=sid, category=category, **data)
    return out


def scenario(name: str) -> Scenario:
    found = catalog()
    key = name.replace("_", "-")
    if key not in found:
        raise ConfigurationError(f"unknown scenario {name!r}; run `sparkchaos scenarios list`")
    return found[key]
