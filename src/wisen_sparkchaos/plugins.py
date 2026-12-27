"""Third-party extensions through Python entry points.

Groups and what an entry point must load to:

* ``wisen_sparkchaos.faults``: a :class:`~wisen_sparkchaos.faults.Fault` subclass
* ``wisen_sparkchaos.rules``: a :class:`~wisen_sparkchaos.rules.Rule` or a list of them
* ``wisen_sparkchaos.workloads``: a workload callable, registered under the entry point's name
* ``wisen_sparkchaos.ai_providers``: a factory ``callable(AISettings) -> AIProvider``

Plugins are trusted local code and are not sandboxed. They load only when :func:`load_plugins` is called (the CLI
does so with ``--plugins``). A plugin that fails is reported and skipped. Safety checks run in the engine for plugin
faults too: the engine reads ``impact()`` and ``fault_category()`` and compares observed with planned impact.
"""

from __future__ import annotations

import importlib.metadata
from typing import Any

from .exceptions import PluginError
from .models import Model

PLUGIN_API = "1"
PREFIX = "wisen_sparkchaos."
GROUPS = ("faults", "rules", "workloads", "ai_providers")
ai_providers: dict[str, Any] = {}


class PluginInfo(Model):
    group: str
    name: str
    distribution: str | None
    loaded: bool = False
    error: str | None = None


def discover() -> list[Any]:
    """Entry points of all groups. Nothing is imported."""
    return [ep for g in GROUPS for ep in importlib.metadata.entry_points(group=PREFIX + g)]


def load_plugins(entry_points: list[Any] | None = None) -> list[PluginInfo]:
    out = []
    for ep in discover() if entry_points is None else entry_points:
        group = ep.group.removeprefix(PREFIX)
        dist = getattr(ep, "dist", None)
        info = PluginInfo(group=group, name=ep.name, distribution=dist.name if dist else None)
        try:
            _register(group, ep.name, ep.load())
            info.loaded = True
        except Exception as exc:  # noqa: BLE001 - one broken plugin must not stop the others
            info.error = f"{type(exc).__name__}: {exc}"
        out.append(info)
    return out


def _register(group: str, name: str, obj: Any) -> None:
    api = str(getattr(obj, "PLUGIN_API", PLUGIN_API))
    if api != PLUGIN_API:
        raise PluginError(f"plugin API {api} is not supported (this version has {PLUGIN_API})")
    if group == "faults":
        from .faults import Fault, register_fault

        if not (isinstance(obj, type) and issubclass(obj, Fault)):
            raise PluginError("a fault plugin must be a Fault subclass")
        register_fault(obj)
    elif group == "rules":
        from .rules import Rule, register_rule

        rules = obj if isinstance(obj, (list, tuple)) else [obj]
        if not all(isinstance(r, Rule) for r in rules):
            raise PluginError("a rule plugin must be a Rule or a list of rules")
        for rule in rules:
            register_rule(rule)
    elif group == "workloads":
        from .experiment import register_workload

        if not callable(obj):
            raise PluginError("a workload plugin must be callable")
        register_workload(name)(obj)
    elif callable(obj):
        ai_providers[name] = obj
    else:
        raise PluginError("an AI provider plugin must be a factory")
