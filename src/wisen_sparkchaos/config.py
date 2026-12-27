"""Session configuration from YAML or TOML, with profiles and overrides."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pydantic import Field, ValidationError

from .exceptions import ConfigurationError
from .models import Model
from .safety import SafetyPolicy
from .security import load_document, parse_document


class RecoverySettings(Model):
    rto_seconds: float | None = Field(None, gt=0)
    rpo_seconds: float | None = Field(None, ge=0)


class ReportingSettings(Model):
    formats: list[str] = Field(default_factory=lambda: ["json", "html"])
    directory: str = "chaos-reports"


class AISettings(Model):
    enabled: bool = False
    provider: str = "anthropic"
    model: str | None = None
    api_key_env: str | None = None
    base_url: str | None = None
    timeout_seconds: float = Field(60, gt=0)
    max_retries: int = Field(2, ge=0, le=10)
    max_requests: int = Field(10, ge=1)
    max_input_tokens: int = Field(20_000, ge=100)
    max_output_tokens: int = Field(4_000, ge=100)


class EnvironmentSettings(Model):
    name: str = "local-test"
    production: bool = False


class ChaosConfig(Model):
    environment: EnvironmentSettings = EnvironmentSettings()
    store: str = ".sparkchaos"
    keep_artifacts: bool = False
    safety: SafetyPolicy = SafetyPolicy()
    recovery: RecoverySettings = RecoverySettings()
    reporting: ReportingSettings = Field(default_factory=ReportingSettings)
    ai: AISettings = AISettings()

    @classmethod
    def load(cls, path: str | Path, profile: str | None = None, overrides: dict[str, Any] | None = None) -> ChaosConfig:
        """Read a file, apply ``profiles.<profile>`` and then ``overrides`` (dotted keys)."""
        return cls.from_dict(load_document(path), profile, overrides)

    @classmethod
    def from_dict(cls, data: dict[str, Any], profile: str | None = None, overrides: dict[str, Any] | None = None) -> ChaosConfig:
        data = dict(data)
        profiles = data.pop("profiles", {}) or {}
        if profile is not None:
            if profile not in profiles:
                raise ConfigurationError(f"unknown profile {profile!r}; available: {', '.join(profiles) or 'none'}")
            data = _merge(data, profiles[profile])
        for key, value in (overrides or {}).items():
            node: Any = value
            for part in reversed(key.split(".")):
                node = {part: node}
            data = _merge(data, node)
        try:
            return cls.model_validate(data)
        except ValidationError as exc:
            lines = [f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()]
            raise ConfigurationError("invalid configuration: " + "; ".join(lines)) from exc


def parse_override(text: str) -> tuple[str, Any]:
    """``safety.max_affected_partitions=2`` becomes ``("safety.max_affected_partitions", 2)``."""
    key, sep, value = text.partition("=")
    if not sep or not key.strip():
        raise ConfigurationError(f"override {text!r} must look like key=value")
    return key.strip(), parse_document(f"v: {value}")["v"]


def _merge(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in extra.items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out
