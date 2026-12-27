"""Experiment definitions, immutable plans and approvals."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from pydantic import ConfigDict, Field, ValidationError

from .consistency import ComparePolicy
from .exceptions import ConfigurationError
from .faults import Fault, build_fault
from .hypotheses import SteadyState
from .models import CheckResult, Model
from .safety import BlastRadius, Environment, SafetyPolicy
from .security import load_document, redact
from .utils import callable_identity, fingerprint, iso, new_id

Workload = Callable[..., Any]
_WORKLOADS: dict[str, Workload] = {}


def register_workload(name: str) -> Callable[[Workload], Workload]:
    """Decorator that lets definition files refer to a workload by name.

    Files can only name workloads that trusted code registered; they can never carry or import code.
    """

    def wrap(fn: Workload) -> Workload:
        current = _WORKLOADS.get(name)
        if current is not None and callable_identity(current) != callable_identity(fn):
            raise ConfigurationError(f"workload {name!r} is already registered")
        _WORKLOADS[name] = fn
        return fn

    return wrap


def workloads() -> dict[str, Workload]:
    return dict(_WORKLOADS)


class RestartPolicy(Model):
    """What the experiment does when the workload fails: the part of a scheduler's restart that is under test."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    max_restarts: int = Field(0, ge=0, le=10)
    delay_seconds: float = Field(0.0, ge=0, le=600)
    withdraw_fault: bool = Field(True, description="End the fault before the restart; False tests a lasting outage")


class Experiment:
    """A workload, the faults to inject and the behaviour that is expected.

    The workload is a callable that takes a :class:`ChaosContext` (parameter named ``ctx`` or ``context``), a
    SparkSession, or nothing. It returns a DataFrame, a dict of DataFrames, or a plain value.
    """

    def __init__(
        self,
        name: str,
        workload: Workload | str,
        fault: Fault | Sequence[Fault],
        hypothesis: SteadyState | None = None,
        *,
        description: str = "",
        restart: RestartPolicy | None = None,
        compare: ComparePolicy | None = None,
        safety: dict[str, Any] | None = None,
        timeout_seconds: float = 600,
        baseline_runs: int = 2,
        warmup_runs: int = 0,
        materialize: str = "auto",
        seed: int = 42,
        tags: Sequence[str] = (),
    ) -> None:
        if not name or len(name) > 200:
            raise ConfigurationError("an experiment needs a name of at most 200 characters")
        faults = [fault] if isinstance(fault, Fault) else list(fault)
        if not faults or not all(isinstance(f, Fault) for f in faults):
            raise ConfigurationError("an experiment needs at least one Fault")
        if len({f.id for f in faults}) != len(faults):
            raise ConfigurationError("two identical faults were given; set name= or change a parameter")
        if not 1 <= baseline_runs <= 20 or not 0 <= warmup_runs <= 5:
            raise ConfigurationError("baseline_runs must be 1 to 20 and warmup_runs 0 to 5")
        if materialize not in ("auto", "local_checkpoint", "parquet"):
            raise ConfigurationError("materialize must be auto, local_checkpoint or parquet")
        if timeout_seconds <= 0:
            raise ConfigurationError("timeout_seconds must be positive")
        self.name, self.workload, self.faults, self.description = name, workload, faults, description
        self.hypothesis = hypothesis or SteadyState(job_completes=True, output_equivalent=True)
        if not self.hypothesis.hypotheses():
            raise ConfigurationError("the hypothesis checks nothing; set at least one expectation")
        self.restart = restart or RestartPolicy()
        if self.hypothesis.recovers and self.restart.max_restarts == 0:
            self.restart = RestartPolicy(max_restarts=1)
        self.compare = compare or ComparePolicy()
        self.safety = dict(safety or {})
        self.timeout_seconds, self.baseline_runs, self.warmup_runs = timeout_seconds, baseline_runs, warmup_runs
        self.materialize, self.seed, self.tags = materialize, seed, sorted(set(tags))

    def resolve_workload(self) -> Workload:
        if callable(self.workload):
            return self.workload
        if self.workload not in _WORKLOADS:
            known = ", ".join(sorted(_WORKLOADS)) or "none"
            raise ConfigurationError(f"workload {self.workload!r} is not registered (registered: {known})")
        return _WORKLOADS[self.workload]

    def replace(self, **changes: Any) -> Experiment:
        """A copy with some constructor arguments changed."""
        kwargs: dict[str, Any] = {
            "name": self.name, "workload": self.workload, "fault": self.faults, "hypothesis": self.hypothesis,
            "description": self.description, "restart": self.restart, "compare": self.compare, "safety": self.safety,
            "timeout_seconds": self.timeout_seconds, "baseline_runs": self.baseline_runs,
            "warmup_runs": self.warmup_runs, "materialize": self.materialize, "seed": self.seed, "tags": self.tags,
        }  # fmt: skip
        return Experiment(**{**kwargs, **changes})

    def definition(self) -> dict[str, Any]:
        """Everything that determines what the experiment does, as plain data."""
        ref = self.workload if isinstance(self.workload, str) else None
        fn = _WORKLOADS.get(ref) if ref else self.workload
        return {
            "name": self.name,
            "description": self.description,
            "workload": {"reference": ref, "identity": callable_identity(fn) if callable(fn) else "not registered"},
            "faults": [f.definition() for f in self.faults],
            "hypothesis": self.hypothesis.definition(),
            "restart": self.restart.model_dump(mode="json"),
            "compare": self.compare.model_dump(mode="json"),
            "safety": redact(self.safety),
            "timeout_seconds": self.timeout_seconds,
            "baseline_runs": self.baseline_runs,
            "warmup_runs": self.warmup_runs,
            "materialize": self.materialize,
            "seed": self.seed,
            "tags": self.tags,
        }

    @classmethod
    def from_definition(cls, data: dict[str, Any], workload: Workload | str | None = None) -> Experiment:
        """Rebuild from :meth:`definition`. Python-only ``checks`` cannot be restored and are refused."""
        hyp = dict(data["hypothesis"])
        if hyp.pop("checks", None):
            raise ConfigurationError("this definition used Python checks; run it from Python instead")
        ref = workload or data["workload"]["reference"]
        if ref is None:
            raise ConfigurationError("the plan was made from an unregistered function; use @register_workload")
        return cls(
            data["name"], ref, [build_fault(f) for f in data["faults"]], SteadyState(**hyp),
            description=data["description"], restart=RestartPolicy(**data["restart"]),
            compare=ComparePolicy(**data["compare"]), safety=data["safety"], timeout_seconds=data["timeout_seconds"],
            baseline_runs=data["baseline_runs"], warmup_runs=data["warmup_runs"], materialize=data["materialize"],
            seed=data["seed"], tags=data["tags"],
        )  # fmt: skip


class _Header(Model):
    name: str
    description: str = ""
    environment: str | None = None
    timeout_seconds: float = Field(600, gt=0)
    seed: int = 42
    baseline_runs: int = 2
    warmup_runs: int = 0
    materialize: str = "auto"
    tags: list[str] = Field(default_factory=list)


class _WorkloadRef(Model):
    name: str = ""
    reference: str


class _Validation(Model):
    compare_schema: bool = False
    compare_rows: bool = False
    method: str | None = None
    keys: list[str] = Field(default_factory=list)
    numeric_tolerance: float = 0.0
    ignore_columns: list[str] = Field(default_factory=list)


class _Reporting(Model):
    formats: list[str] = Field(default_factory=lambda: ["json"])


class ExperimentFile(Model):
    """The schema of an experiment definition file."""

    experiment: _Header
    workload: _WorkloadRef
    hypothesis: dict[str, Any] = Field(default_factory=dict)
    fault: dict[str, Any] | None = None
    faults: list[dict[str, Any]] = Field(default_factory=list)
    restart: RestartPolicy = RestartPolicy()
    safety: dict[str, Any] = Field(default_factory=dict)
    validation: _Validation = _Validation()
    reporting: _Reporting = _Reporting()


class LoadedExperiment(Model):
    """An experiment from a file, plus the settings that apply to the session and to reports."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)
    experiment: Experiment
    environment: str | None
    formats: list[str]


def experiment_from_dict(data: dict[str, Any]) -> LoadedExperiment:
    try:
        doc = ExperimentFile.model_validate(data)
        faults = [build_fault(f) for f in ([doc.fault] if doc.fault else []) + doc.faults]
        hyp = dict(doc.hypothesis)
        if doc.validation.compare_schema:
            hyp.setdefault("schema_preserved", True)
        if doc.validation.compare_rows:
            hyp.setdefault("output_equivalent", True)
        if "checks" in hyp:
            raise ConfigurationError("hypothesis.checks are Python functions and cannot be given in a file")
        safety = dict(doc.safety)
        timeout = float(safety.pop("timeout_seconds", doc.experiment.timeout_seconds))
        v = doc.validation
        method: Any = v.method or ("keyed" if v.keys else "exact")
        exp = Experiment(
            doc.experiment.name, doc.workload.reference, faults, SteadyState(**hyp) if hyp else None,
            description=doc.experiment.description, restart=doc.restart,
            compare=ComparePolicy(
                method=method, keys=tuple(v.keys), numeric_tolerance=v.numeric_tolerance, ignore_columns=tuple(v.ignore_columns)
            ),
            safety=safety, timeout_seconds=min(timeout, doc.experiment.timeout_seconds),
            baseline_runs=doc.experiment.baseline_runs, warmup_runs=doc.experiment.warmup_runs,
            materialize=doc.experiment.materialize, seed=doc.experiment.seed, tags=doc.experiment.tags,
        )  # fmt: skip
        SafetyPolicy().merged_with_overrides(safety)  # reject unknown or forbidden keys while validating
    except ValidationError as exc:
        lines = [f"{'.'.join(map(str, e['loc'])) or 'document'}: {e['msg']}" for e in exc.errors()]
        raise ConfigurationError("invalid experiment definition: " + "; ".join(lines)) from exc
    return LoadedExperiment(experiment=exp, environment=doc.experiment.environment, formats=doc.reporting.formats)


def load_experiment(path: str | Path) -> LoadedExperiment:
    """Read a YAML, JSON or TOML definition. Needs neither Spark nor the workload to be importable."""
    return experiment_from_dict(load_document(path))


class Approval(Model):
    """Consent to run one exact plan before a deadline."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    plan_id: str
    fingerprint: str
    approver: str
    approved_at: float
    expires_at: float
    environment: str


class Plan:
    """What will happen, computed without touching anything. The fingerprint covers every part of it."""

    def __init__(
        self, experiment: Experiment, environment: Environment, policy: SafetyPolicy, checks: list[CheckResult],
        warnings: list[str], impact: BlastRadius,
    ) -> None:  # fmt: skip
        self.id = new_id("plan")
        self.experiment, self.environment, self.policy = experiment, environment, policy
        self.checks, self.warnings, self.impact = checks, warnings, impact
        self.created_at = time.time()
        self.expires_at = self.created_at + policy.approval_ttl_seconds
        self.fingerprint = self.compute_fingerprint()

    def compute_fingerprint(self) -> str:
        return fingerprint(
            {
                "definition": self.experiment.definition(),
                "environment": self.environment.model_dump(mode="json"),
                "policy": self.policy.model_dump(mode="json"),
                "impact": self.impact.model_dump(mode="json"),
                "expires_at": self.expires_at,
            }
        )

    @property
    def scope_fingerprint(self) -> str:
        """Like ``fingerprint`` without the session and expiry, to match a stored plan with its later execution."""
        env = self.environment
        return fingerprint(
            {
                "definition": self.experiment.definition(),
                "environment": [env.name, env.type, env.master, env.production],
                "policy": self.policy.model_dump(mode="json"),
                "impact": self.impact.model_dump(mode="json"),
            }
        )

    @property
    def safe(self) -> bool:
        return all(c.passed for c in self.checks)

    @property
    def targets(self) -> list[str]:
        return [t for f in self.experiment.faults for t in f.targets()]

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "fingerprint": self.fingerprint,
            "scope_fingerprint": self.scope_fingerprint,
            "created_at": iso(self.created_at),
            "expires_at": iso(self.expires_at),
            "safe": self.safe,
            "definition": self.experiment.definition(),
            "environment": self.environment.model_dump(mode="json"),
            "policy": self.policy.model_dump(mode="json"),
            "targets": self.targets,
            "blast_radius": self.impact.model_dump(mode="json"),
            "checks": [c.model_dump() for c in self.checks],
            "warnings": self.warnings,
        }

    def preview(self) -> None:
        from .reporting.console import print_plan

        print_plan(self.to_dict())

    def show_targets(self) -> None:
        from .reporting.console import print_plan

        print_plan(self.to_dict(), only="targets")

    def show_blast_radius(self) -> None:
        from .reporting.console import print_plan

        print_plan(self.to_dict(), only="blast_radius")

    def show_safety_checks(self) -> None:
        from .reporting.console import print_plan

        print_plan(self.to_dict(), only="checks")
