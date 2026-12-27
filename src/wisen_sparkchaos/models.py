"""Typed data models shared by every subsystem."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

SCHEMA_VERSION = "1"


class StrEnum(str, Enum):
    def __str__(self) -> str:
        return str(self.value)


class Phase(StrEnum):
    CREATED = "created"
    VALIDATING = "validating"
    AWAITING_APPROVAL = "awaiting_approval"
    BASELINE = "baseline_measurement"
    READY = "ready"
    FAULT_INJECTION = "fault_injection"
    OBSERVATION = "observation"
    RECOVERY = "recovery"
    VALIDATION = "validation"
    CLEANUP = "cleanup"
    COMPLETED = "completed"
    FAILED = "failed"
    ABORTED = "aborted"
    CLEANUP_REQUIRED = "cleanup_required"


TERMINAL = frozenset({Phase.COMPLETED, Phase.FAILED, Phase.ABORTED, Phase.CLEANUP_REQUIRED})


class Verdict(StrEnum):
    """What the experiment says about the workload. Separate from whether the procedure finished."""

    PASSED = "passed"
    FAILED = "failed"
    INCONCLUSIVE = "inconclusive"


class Outcome(StrEnum):
    PASSED = "passed"
    FAILED = "failed"
    INCONCLUSIVE = "inconclusive"
    NOT_EVALUATED = "not_evaluated"
    UNSUPPORTED = "unsupported"


class Severity(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INFO = "informational"


SEVERITY_WEIGHT = {
    Severity.CRITICAL: 5.0,
    Severity.HIGH: 3.0,
    Severity.MEDIUM: 2.0,
    Severity.LOW: 1.0,
    Severity.INFO: 0.0,
}


class FaultCategory(StrEnum):
    SYNTHETIC = "synthetic"
    APPLICATION = "application"
    ENVIRONMENT = "environment"
    INFRASTRUCTURE = "infrastructure"


class ResilienceCategory(StrEnum):
    EXECUTOR = "executor_fault_tolerance"
    DRIVER = "driver_recovery"
    TASK_RETRY = "task_retry"
    STAGE = "stage_recovery"
    MEMORY = "memory"
    CPU = "cpu"
    STORAGE = "storage"
    NETWORK = "network_dependency"
    SHUFFLE = "shuffle"
    DATA_QUALITY = "data_quality"
    SCHEMA = "schema_drift"
    DEPENDENCY = "external_dependency"
    STREAMING = "streaming"
    CHECKPOINT = "checkpoint_recovery"
    CONSISTENCY = "data_consistency"
    IDEMPOTENCY = "idempotency"
    DISASTER = "disaster_recovery"
    OBSERVABILITY = "observability"


class SourceType(StrEnum):
    INJECTED = "injected"
    OBSERVED = "observed"
    INFERRED = "inferred"
    SYNTHETIC = "synthetic_measurement"
    HISTORICAL = "historical"


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Evidence(Model):
    id: str
    experiment_id: str
    fault_id: str | None = None
    source_type: SourceType
    source: str
    collected_at: str
    event_time: str | None = None
    component: str
    summary: str
    attributes: dict[str, Any] = Field(default_factory=dict)
    redacted: bool = True
    sha256: str = ""


class Transition(Model):
    phase: Phase
    at: str
    reason: str = ""


class Metric(Model):
    """A measured value. ``value`` is None when it could not be measured, and ``note`` says why."""

    value: float | bool | None = None
    unit: str = ""
    source: SourceType = SourceType.OBSERVED
    note: str = ""


class HypothesisResult(Model):
    name: str
    metric: str
    outcome: Outcome
    expected: str
    observed: str
    severity: Severity
    reason: str = ""


class CheckResult(Model):
    id: str
    passed: bool
    message: str


class RunRecord(Model):
    """One execution of the workload."""

    role: str  # warmup | baseline | determinism | fault | recovery
    index: int = 0
    completed: bool
    duration_seconds: float
    started_at: str
    error_type: str | None = None
    error: str | None = None
    error_injected: bool | None = None
    spark: dict[str, float] = Field(default_factory=dict)
    jobs: list[dict[str, Any]] = Field(default_factory=list)


class CallAttempt(Model):
    """One attempt of an instrumented call made through ``ctx.call``."""

    target: str
    operation: str
    role: str
    index: int
    started: float
    duration: float
    ok: bool
    error_type: str | None = None
    injected: bool = False
    permanent: bool = False


class CleanupAction(Model):
    id: str
    kind: str  # remove_dir | stop_process | restore_conf | release_checkpoint | withdraw_fault
    target: str
    detail: dict[str, Any] = Field(default_factory=dict)
    done: bool = False
    verified: bool = False
    error: str | None = None


class CleanupReport(Model):
    complete: bool
    actions: list[CleanupAction] = Field(default_factory=list)

    @property
    def unresolved(self) -> list[CleanupAction]:
        return [a for a in self.actions if not a.verified]

    def checklist(self) -> list[str]:
        return [f"{a.kind}: {a.target} ({a.error or 'not verified'})" for a in self.unresolved]


class Finding(Model):
    rule_id: str
    name: str
    category: ResilienceCategory | None = None
    severity: Severity
    confidence: str
    message: str
    impact: str
    remediation: str
    validation: str
    evidence: list[str] = Field(default_factory=list)
    experiment_ids: list[str] = Field(default_factory=list)
