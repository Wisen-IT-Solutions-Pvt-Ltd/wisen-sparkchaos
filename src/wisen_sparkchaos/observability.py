"""Optional, opt-in metrics and notifications. Nothing here runs unless you call it."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .exceptions import ConfigurationError, OptionalDependencyError
from .models import Phase
from .security import redact

if TYPE_CHECKING:
    from .chaos import SparkChaos
    from .results import ExperimentResult


class PrometheusMetrics:
    """Prometheus collectors. Labels are limited to verdict, phase and category to keep cardinality low."""

    def __init__(self, registry: Any = None) -> None:
        try:
            import prometheus_client as prom
        except ImportError as exc:
            raise OptionalDependencyError("Prometheus metrics", "observability", "prometheus-client") from exc
        self.registry = registry or prom.CollectorRegistry()
        self._prom = prom
        kw: Any = {"registry": self.registry}
        self.active = prom.Gauge("sparkchaos_active_experiments", "Experiments in progress", **kw)
        self.finished = prom.Counter("sparkchaos_experiments", "Finished experiments", ["verdict", "phase"], **kw)
        self.hypotheses = prom.Counter("sparkchaos_hypotheses", "Evaluated hypotheses", ["outcome"], **kw)
        self.recovery = prom.Histogram(
            "sparkchaos_recovery_seconds", "Observed recovery time", buckets=(1, 5, 15, 30, 60, 120, 300, 900), **kw
        )
        self.cleanup_failures = prom.Counter("sparkchaos_cleanup_failures", "Experiments with open cleanup", **kw)
        self._running: set[str] = set()

    def attach(self, chaos: SparkChaos) -> None:
        """Track the number of active experiments of ``chaos``."""

        def on_change(exp_id: str, phase: Phase, reason: str) -> None:
            if phase is Phase.VALIDATING:
                self._running.add(exp_id)
            elif phase in (Phase.COMPLETED, Phase.FAILED, Phase.ABORTED, Phase.CLEANUP_REQUIRED):
                self._running.discard(exp_id)
            self.active.set(len(self._running))

        chaos.on_transition(on_change)

    def observe(self, result: ExperimentResult) -> None:
        self.finished.labels(result.verdict.value, result.phase.value).inc()
        for h in result.hypotheses:
            self.hypotheses.labels(h.outcome.value).inc()
        seconds = result.metric("recovery_seconds")
        if seconds is not None:
            self.recovery.observe(float(seconds))
        if not result.cleanup.complete:
            self.cleanup_failures.inc()

    def text(self) -> str:
        """The exposition format, for a scrape endpoint or the node exporter's textfile collector."""
        data: bytes = self._prom.generate_latest(self.registry)
        return data.decode("utf-8")


def webhook_payload(result: ExperimentResult) -> dict[str, Any]:
    """A short summary without evidence, error texts or configuration."""
    payload: dict[str, Any] = redact(
        {
            "experiment": result.name,
            "id": result.id,
            "verdict": result.verdict.value,
            "phase": result.phase.value,
            "failed_hypotheses": [h.name for h in result.hypotheses if h.outcome.value == "failed"],
            "findings": [f.rule_id for f in result.findings],
            "cleanup_complete": result.cleanup.complete,
        }
    )
    return payload


def notify(url: str, result: ExperimentResult, *, timeout: float = 10, client: Any = None) -> int:
    """POST the summary to a webhook that you name. HTTPS is required except for loopback addresses."""
    import httpx

    parsed = httpx.URL(url)
    if parsed.scheme != "https" and parsed.host not in ("127.0.0.1", "localhost", "::1"):
        raise ConfigurationError("webhooks must use https")
    owned = client is None
    client = client or httpx.Client(timeout=timeout, follow_redirects=False)
    try:
        response = client.post(url, json=webhook_payload(result))
    finally:
        if owned:
            client.close()
    return int(response.status_code)
