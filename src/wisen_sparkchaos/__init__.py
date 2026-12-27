"""wisen-sparkchaos: controlled fault injection and resilience testing for Apache PySpark.

Names are loaded on first use, so importing the package needs neither PySpark nor Java and starts nothing.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from ._version import __version__

_EXPORTS = {
    "chaos": ["SparkChaos", "ToleranceReport"],
    "config": ["ChaosConfig"],
    "campaign": ["Campaign", "CampaignReport"],
    "comparison": ["ComparisonReport", "compare_experiments"],
    "consistency": ["ComparePolicy", "ConsistencyReport", "ConsistencyValidator", "DuplicateDetector"],
    "driver": ["DriverKill", "driver_workload"],
    "exceptions": ["ChaosError", "SimulatedFault", "is_simulated"],
    "experiment": ["Approval", "Experiment", "Plan", "RestartPolicy", "load_experiment", "register_workload"],
    "faults": [
        "CheckpointFault", "DataCorruption", "DependencyFault", "ExecutorLoss", "Fault", "InterruptionFault", "NetworkFault",
        "ResourcePressure", "Schedule", "SchemaDrift", "ServiceFault", "SkewFault", "SparkConfFault", "StorageFault",
        "TaskFailure", "UdfFault", "ViewFault", "register_exception", "register_fault", "skew_ratio",
    ],
    "hypotheses": ["Hypothesis", "SteadyState"],
    "models": ["Phase", "ResilienceCategory", "Severity", "Verdict"],
    "proxy": ["ChaosProxy", "ToxiproxyController"],
    "recovery": ["RecoveryObjectives", "RecoveryReport"],
    "results": ["ExperimentResult"],
    "retry": ["RetryPolicy", "analyze_retries"],
    "runtime": ["ChaosContext"],
    "safety": ["BlastRadius", "Environment", "SafetyPolicy"],
    "scoring": ["ResilienceScore", "Risk"],
    "store": ["Store"],
    "streaming": ["StreamFault", "StreamingChaos", "append_sink", "idempotent_sink", "streaming_workload"],
    "stress": ["LoadReport", "load_ramp"],
}  # fmt: skip
_WHERE = {name: module for module, names in _EXPORTS.items() for name in names}

__all__ = ["__version__", *sorted(_WHERE)]

if TYPE_CHECKING:
    from .campaign import Campaign, CampaignReport
    from .chaos import SparkChaos, ToleranceReport
    from .comparison import ComparisonReport, compare_experiments
    from .config import ChaosConfig
    from .consistency import ComparePolicy, ConsistencyReport, ConsistencyValidator, DuplicateDetector
    from .driver import DriverKill, driver_workload
    from .exceptions import ChaosError, SimulatedFault, is_simulated
    from .experiment import Approval, Experiment, Plan, RestartPolicy, load_experiment, register_workload
    from .faults import (
        CheckpointFault,
        DataCorruption,
        DependencyFault,
        ExecutorLoss,
        Fault,
        InterruptionFault,
        NetworkFault,
        ResourcePressure,
        Schedule,
        SchemaDrift,
        ServiceFault,
        SkewFault,
        SparkConfFault,
        StorageFault,
        TaskFailure,
        UdfFault,
        ViewFault,
        register_exception,
        register_fault,
        skew_ratio,
    )
    from .hypotheses import Hypothesis, SteadyState
    from .models import Phase, ResilienceCategory, Severity, Verdict
    from .proxy import ChaosProxy, ToxiproxyController
    from .recovery import RecoveryObjectives, RecoveryReport
    from .results import ExperimentResult
    from .retry import RetryPolicy, analyze_retries
    from .runtime import ChaosContext
    from .safety import BlastRadius, Environment, SafetyPolicy
    from .scoring import ResilienceScore, Risk
    from .store import Store
    from .streaming import StreamFault, StreamingChaos, append_sink, idempotent_sink, streaming_workload
    from .stress import LoadReport, load_ramp


def __getattr__(name: str) -> Any:
    if name in _WHERE:
        value = getattr(importlib.import_module(f".{_WHERE[name]}", __name__), name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(__all__)
