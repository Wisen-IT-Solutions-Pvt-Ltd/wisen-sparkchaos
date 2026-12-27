"""Mandatory safety policy, blast radius limits and environment identity.

Policies only ever get stricter: :meth:`SafetyPolicy.tightened_by` takes the lower limit of each pair.
A definition file can therefore lower a limit that the session or administrator set, never raise it.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Literal

from pydantic import ConfigDict, Field, ValidationError, model_validator

from .exceptions import ConfigurationError, SafetyViolation
from .models import CheckResult, Model

ADMIN_POLICY_ENV = "SPARKCHAOS_ADMIN_POLICY"
_PROD = re.compile(r"(?i)(^|[^a-z])(prod|production|prd|live)([^a-z]|$)")
_NOT_PROD = re.compile(r"(?i)(^|[^a-z])(non|pre|not)[-_ ]?(prod|production|prd|live)([^a-z]|$)")
_LOCAL = re.compile(r"^local(\[[^\]]*\])?$")
_LOCAL_CLUSTER = re.compile(r"^local-cluster\[\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*\]$")


class BlastRadius(Model):
    """How much an experiment may touch, or is intended to touch."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    executors: int = Field(0, ge=0)
    processes: int = Field(0, ge=0)
    partitions: int = Field(0, ge=0)
    record_fraction: float = Field(0.0, ge=0, le=1)
    services: int = Field(0, ge=0)
    cpu_workers: int = Field(0, ge=0)
    memory_mb: int = Field(0, ge=0)
    storage_mb: int = Field(0, ge=0)
    concurrent_faults: int = Field(0, ge=0)
    duration_seconds: float = Field(0.0, ge=0)

    @classmethod
    def combine(cls, parts: Iterable[BlastRadius]) -> BlastRadius:
        """Sum every dimension: concurrent faults share one budget."""
        items = list(parts)
        total: dict[str, Any] = {}
        for name in cls.model_fields:
            values = [getattr(p, name) for p in items]
            if name == "duration_seconds":
                total[name] = max(values, default=0.0)
            elif name == "record_fraction":
                total[name] = min(1.0, sum(values))
            else:
                total[name] = sum(values)
        return cls(**total)


class SafetyPolicy(Model):
    """Limits enforced by the engine on every interface. The defaults allow bounded synthetic faults only."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    allow_production: Literal[False] = False
    allow_environment_faults: bool = False
    allow_infrastructure_faults: bool = False
    require_approval: bool = True
    cleanup_required: Literal[True] = True
    approval_ttl_seconds: float = Field(3600, gt=0, le=86_400)

    allowed_environments: tuple[str, ...] | None = None
    denied_environments: tuple[str, ...] = ()
    allowed_masters: tuple[str, ...] = ()
    allowed_targets: tuple[str, ...] | None = None
    allowed_control_hosts: tuple[str, ...] = ("127.0.0.1", "localhost", "::1")

    max_duration_seconds: float = Field(300, gt=0, le=3600)
    max_experiment_seconds: float = Field(1800, gt=0, le=14_400)
    max_affected_executors: int = Field(1, ge=0)
    max_affected_processes: int = Field(1, ge=0)
    max_affected_partitions: int = Field(4, ge=0)
    max_affected_record_fraction: float = Field(1.0, ge=0, le=1)
    max_affected_services: int = Field(2, ge=0)
    max_cpu_workers: int = Field(2, ge=0)
    max_memory_mb: int = Field(256, ge=0)
    max_temporary_storage_mb: int = Field(1024, ge=0)
    max_concurrent_faults: int = Field(1, ge=1)
    max_dataset_rows: int = Field(10_000_000, ge=1)

    @model_validator(mode="before")
    @classmethod
    def _no_bypass(cls, data: Any) -> Any:
        if isinstance(data, dict):
            if data.get("allow_production"):
                raise ValueError("allow_production cannot be enabled: production targeting is not supported")
            if data.get("cleanup_required") is False:
                raise ValueError("cleanup_required cannot be disabled")
        return data

    def tightened_by(self, other: SafetyPolicy | None) -> SafetyPolicy:
        if other is None:
            return self
        out: dict[str, Any] = {}
        for name in type(self).model_fields:
            a, b = getattr(self, name), getattr(other, name)
            if name in ("allow_production", "cleanup_required"):
                out[name] = a
            elif name.startswith("allow_"):
                out[name] = a and b
            elif name == "require_approval":
                out[name] = a or b
            elif name == "denied_environments":
                out[name] = tuple(sorted({*a, *b}))
            elif name in ("allowed_environments", "allowed_targets"):
                out[name] = b if a is None else a if b is None else tuple(x for x in a if x in b)
            elif name in ("allowed_masters", "allowed_control_hosts"):
                out[name] = tuple(x for x in a if x in b)
            else:
                out[name] = min(a, b)
        return SafetyPolicy(**out)

    def merged_with_overrides(self, overrides: dict[str, Any]) -> SafetyPolicy:
        """Tighten by a partial mapping (from a definition file): unspecified keys keep this policy's value."""
        if not overrides:
            return self
        base = self.model_dump()
        unknown = set(overrides) - set(base)
        if unknown:
            raise ConfigurationError(f"unknown safety settings: {', '.join(sorted(unknown))}")
        try:
            return self.tightened_by(SafetyPolicy(**{**base, **overrides}))
        except ValidationError as exc:
            raise ConfigurationError(f"invalid safety settings: {exc}") from exc


def admin_policy() -> SafetyPolicy | None:
    """The administrator policy named by ``SPARKCHAOS_ADMIN_POLICY``. A broken file is an error, not ignored."""
    path = os.environ.get(ADMIN_POLICY_ENV)
    if not path:
        return None
    from .security import load_document

    data = load_document(Path(path))
    try:
        return SafetyPolicy(**data.get("safety", data))
    except ValidationError as exc:
        raise ConfigurationError(f"administrator policy {path} is invalid: {exc}") from exc


class Environment(Model):
    """A declared environment plus what was verified about the running session."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    name: str = "local-test"
    type: Literal["local", "local-cluster", "remote", "none"] = "local"
    production: bool = False
    master: str | None = None
    application_id: str | None = None

    @property
    def looks_like_production(self) -> bool:
        return self.production or bool(_PROD.search(self.name) and not _NOT_PROD.search(self.name))

    @property
    def is_local(self) -> bool:
        return self.master is None or bool(_LOCAL.match(self.master))

    @property
    def local_cluster_workers(self) -> int | None:
        m = _LOCAL_CLUSTER.match(self.master or "")
        return int(m.group(1)) if m else None

    @classmethod
    def identify(cls, name: str, spark: Any = None, production: bool = False, planned_master: str | None = None) -> Environment:
        """Read the identity from the session itself. The declared name can only add restrictions."""
        from .sparkio import application_id, master

        if spark is None and planned_master is None:
            return cls(name=name, type="none", production=production)
        m = master(spark) if spark is not None else str(planned_master)
        kind: Any = "local" if _LOCAL.match(m) else "local-cluster" if _LOCAL_CLUSTER.match(m) else "remote"
        return cls(name=name, type=kind, production=production, master=m, application_id=application_id(spark) if spark else None)


def _limit(cid: str, label: str, wanted: float, allowed: float) -> CheckResult:
    return CheckResult(id=cid, passed=wanted <= allowed, message=f"{label}: {wanted:g} planned, {allowed:g} allowed")


def evaluate(
    policy: SafetyPolicy,
    env: Environment,
    faults: list[Any],
    impact: BlastRadius,
    timeout_seconds: float,
) -> list[CheckResult]:
    """Run every check. Callers must refuse to continue unless all of them passed."""
    from .models import FaultCategory

    checks: list[CheckResult] = []

    def add(cid: str, ok: bool, message: str) -> None:
        checks.append(CheckResult(id=cid, passed=ok, message=message))

    add("env-not-production", not env.looks_like_production, f"environment {env.name!r} is not a production target")
    add("env-not-denied", env.name not in policy.denied_environments, f"environment {env.name!r} is not on the denylist")
    if policy.allowed_environments is not None:
        add("env-allowed", env.name in policy.allowed_environments, f"environment {env.name!r} is on the allowlist")
    verified = env.is_local or env.local_cluster_workers is not None or env.master in policy.allowed_masters
    add(
        "env-identity",
        verified,
        f"Spark master {env.master} must be local or listed in safety.allowed_masters"
        if env.master
        else "no Spark session is used",
    )
    categories = {f.fault_category() for f in faults}
    if FaultCategory.ENVIRONMENT in categories:
        add(
            "environment-faults-enabled",
            policy.allow_environment_faults and env.type != "remote",
            "resource-pressure and process faults need safety.allow_environment_faults and a local session",
        )
    if FaultCategory.INFRASTRUCTURE in categories:
        add(
            "infrastructure-faults-enabled",
            policy.allow_infrastructure_faults,
            "infrastructure faults need safety.allow_infrastructure_faults",
        )
    targets = [t for f in faults for t in f.targets()]
    add("targets-explicit", all(t and not any(c in t for c in "*?") for t in targets), "every fault target is explicit")
    if policy.allowed_targets is not None:
        bad = sorted(set(targets) - set(policy.allowed_targets))
        add("targets-allowed", not bad, "targets are allowlisted" if not bad else f"targets not allowlisted: {bad}")
    for fault in faults:
        for cid, ok, message in fault.preconditions(env, policy):
            add(f"{fault.type}:{cid}", ok, message)
    keys = [k for f in faults for k in f.conflict_keys()]
    clash = sorted({k for k in keys if keys.count(k) > 1})
    add("faults-compatible", not clash, "faults do not conflict" if not clash else f"faults conflict on {clash}")

    checks += [
        _limit("limit-duration", "fault duration (s)", impact.duration_seconds, policy.max_duration_seconds),
        _limit("limit-runtime", "experiment timeout (s)", timeout_seconds, policy.max_experiment_seconds),
        _limit("limit-executors", "affected executors", impact.executors, policy.max_affected_executors),
        _limit("limit-processes", "affected processes", impact.processes, policy.max_affected_processes),
        _limit("limit-partitions", "affected partitions", impact.partitions, policy.max_affected_partitions),
        _limit("limit-records", "affected record fraction", impact.record_fraction, policy.max_affected_record_fraction),
        _limit("limit-services", "affected services", impact.services, policy.max_affected_services),
        _limit("limit-cpu", "CPU workers", impact.cpu_workers, policy.max_cpu_workers),
        _limit("limit-memory", "memory (MB)", impact.memory_mb, policy.max_memory_mb),
        _limit("limit-storage", "temporary storage (MB)", impact.storage_mb, policy.max_temporary_storage_mb),
        _limit("limit-concurrency", "concurrent faults", impact.concurrent_faults, policy.max_concurrent_faults),
    ]
    return checks


def require(checks: list[CheckResult]) -> None:
    failed = [c for c in checks if not c.passed]
    if failed:
        raise SafetyViolation("; ".join(f"{c.id}: {c.message}" for c in failed))
