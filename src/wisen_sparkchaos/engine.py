"""Runs one approved plan through the experiment lifecycle."""

from __future__ import annotations

import inspect
import platform
import shutil
import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from . import sparkio
from ._version import __version__
from .consistency import ConsistencyReport, compare
from .exceptions import ChaosError, ExperimentAborted, LifecycleError, is_simulated
from .experiment import Approval, Experiment, Plan
from .hypotheses import verdict
from .models import (
    CleanupAction,
    CleanupReport,
    Evidence,
    HypothesisResult,
    Metric,
    Outcome,
    Phase,
    RunRecord,
    SourceType,
    Transition,
    Verdict,
)
from .results import ExperimentResult
from .retry import analyze_retries
from .rules import diagnose
from .runtime import AbortSignal, ChaosContext, FaultRuntime, Watchdog
from .security import redact, redact_text
from .store import Store
from .utils import fingerprint, iso, new_id, utc_now

P = Phase
_END = {P.CLEANUP}
ALLOWED: dict[Phase, set[Phase]] = {
    P.CREATED: {P.VALIDATING, P.FAILED},
    P.VALIDATING: {P.AWAITING_APPROVAL} | _END,
    P.AWAITING_APPROVAL: {P.BASELINE} | _END,
    P.BASELINE: {P.READY} | _END,
    P.READY: {P.FAULT_INJECTION} | _END,
    P.FAULT_INJECTION: {P.OBSERVATION} | _END,
    P.OBSERVATION: {P.RECOVERY} | _END,
    P.RECOVERY: {P.VALIDATION} | _END,
    P.VALIDATION: _END,
    P.CLEANUP: {P.COMPLETED, P.FAILED, P.ABORTED, P.CLEANUP_REQUIRED},
}
MAX_ERROR = 3000


def invoke(workload: Callable[..., Any], ctx: ChaosContext) -> Any:
    """Call the workload with the context, the SparkSession or nothing, depending on its first parameter."""
    try:
        params = [
            p for p in inspect.signature(workload).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD) and p.default is p.empty
        ]  # fmt: skip
    except (TypeError, ValueError):
        params = []
    if not params:
        return workload()
    if len(params) > 1:
        raise ChaosError("a workload takes at most one required argument: ctx or spark")
    return workload(ctx.spark if params[0].name in ("spark", "session", "spark_session") else ctx)


class Execution:
    """State of one running experiment."""

    def __init__(
        self, plan: Plan, approval: Approval | None, *, store: Store, spark: Any, endpoints: dict[str, Any],
        signal: AbortSignal, listeners: list[Callable[[str, Phase, str], None]], campaign_id: str | None, exp_id: str,
        keep_artifacts: bool,
    ) -> None:  # fmt: skip
        self.plan, self.approval, self.store, self.spark = plan, approval, store, spark
        self.exp: Experiment = plan.experiment
        self.id, self.campaign_id, self.signal, self.listeners = exp_id, campaign_id, signal, listeners
        self.keep_artifacts = keep_artifacts
        self.phase = P.CREATED
        self.transitions: list[Transition] = []
        self.runs: list[RunRecord] = []
        self.contexts: list[ChaosContext] = []
        self.limitations: list[str] = list(plan.warnings)
        self.metrics: dict[str, Metric] = {}
        self.snapshots: list[sparkio.Snapshot] = []
        self.started = utc_now()
        self.reason = ""
        self.run_dir = store.runs / exp_id
        self.run_dir.mkdir(parents=True)
        self.rt = FaultRuntime(
            experiment_id=exp_id, run_dir=self.run_dir, spark=spark, faults=self.exp.faults, signal=signal,
            save_action=lambda a: store.save_action(exp_id, a), endpoints=endpoints,
        )  # fmt: skip
        self.rt.journal("remove_dir", str(self.run_dir), {})
        self.workload = self.exp.resolve_workload()
        infra = any(f.impact().executors for f in self.exp.faults)
        self.method = ("parquet" if infra else "local_checkpoint") if self.exp.materialize == "auto" else self.exp.materialize
        self._group = ""

    # lifecycle --------------------------------------------------------------------------------------
    def to(self, phase: Phase, reason: str = "") -> None:
        if phase not in ALLOWED.get(self.phase, set()):
            raise LifecycleError(f"cannot go from {self.phase} to {phase}")
        self.phase = phase
        at = self.store.transition(self.id, phase, reason)
        self.transitions.append(Transition(phase=phase, at=at, reason=reason))
        for listener in self.listeners:
            try:
                listener(self.id, phase, reason)
            except Exception as exc:  # noqa: BLE001 - observers must not influence the experiment
                self.limitations.append(f"a listener raised {type(exc).__name__}")

    def execute(self) -> ExperimentResult:
        outcome = P.COMPLETED
        interrupted: BaseException | None = None
        self.to(P.VALIDATING)
        self.to(P.AWAITING_APPROVAL, f"approved by {self.approval.approver}" if self.approval else "approval not required")
        dog = Watchdog(
            self.signal,
            deadline=time.monotonic() + self.exp.timeout_seconds,
            abort_file=self.store.abort_file(self.id),
            tick=self.rt.tick,
            excess=self._excess,
            on_abort=self._cancel_jobs,
            heartbeat=lambda: self.store.heartbeat(self.id),
        )
        report: ConsistencyReport | None = None
        with dog:
            try:
                report = self._phases()
            except ExperimentAborted as exc:
                outcome, self.reason = P.ABORTED, str(exc)
            except KeyboardInterrupt as exc:
                outcome, self.reason, interrupted = P.ABORTED, "interrupted from the keyboard", exc
            except Exception as exc:  # noqa: BLE001 - every error ends in cleanup and is reported in the result
                outcome, self.reason = P.FAILED, redact_text(f"{type(exc).__name__}: {exc}", MAX_ERROR)
            events = self.rt.events()
            self.to(P.CLEANUP, self.reason)
            cleanup = self._cleanup()
        if not cleanup.complete:
            outcome = P.CLEANUP_REQUIRED
        result = self._result(outcome, events, cleanup, report)
        self.to(outcome, self.reason)
        result.transitions = list(self.transitions)
        self.store.finish(self.id, result.verdict.value, result.model_dump(mode="json"), result.evidence)
        self.store.abort_file(self.id).unlink(missing_ok=True)
        if interrupted is not None:
            raise interrupted
        return result

    def _phases(self) -> ConsistencyReport | None:
        """Baseline, fault, recovery, validation. Returns the output comparison."""
        exp, sig = self.exp, self.signal
        self.to(P.BASELINE)
        for i in range(exp.warmup_runs):
            self._require(self._run("warmup", i))
        cached = sparkio.persistent_rdd_count(self.spark) if self.spark else 0
        outputs = [self._require(self._run("baseline", i)) for i in range(exp.baseline_runs)]
        if self.spark is not None:
            held = sum(s._rdd is not None for s in self.snapshots)
            left = max(0, sparkio.persistent_rdd_count(self.spark) - cached - held)
            self.metrics["leaked_cached_rdds"] = Metric(value=float(left))
        baseline = outputs[0]
        deterministic: bool | None = None
        if exp.hypothesis.needs_output():
            if len(outputs) > 1:
                deterministic = compare(outputs[0], outputs[-1], exp.compare).equivalent
            else:
                self.limitations.append("only one baseline run: the output was not checked for determinism")
        self.metrics["deterministic"] = Metric(value=deterministic, note="" if len(outputs) > 1 else "one baseline run")
        sig.check()

        self.to(P.READY)
        self.to(P.FAULT_INJECTION)
        record, output = self._run("fault", 0, begin=True)
        self.to(P.OBSERVATION)
        sig.check()
        self.rt.resolve_deferred()
        self.to(P.RECOVERY)
        final, last = output, record
        restarts = 0 if exp.hypothesis.fails_with else exp.restart.max_restarts
        if record.completed or exp.restart.withdraw_fault or not restarts:
            self.rt.withdraw_all()
        for i in range(restarts):
            if last.completed:
                break
            sig.sleep(exp.restart.delay_seconds)
            last, final = self._run("recovery", i)
        self.rt.end()
        self.rt.withdraw_all()
        sig.check()

        self.to(P.VALIDATION)
        report = None
        if exp.hypothesis.needs_output() and last.completed:
            report = compare(baseline, final, exp.compare)
        self._measure(record, last, final, report)
        sig.check()
        return report

    def _require(self, run: tuple[RunRecord, Any]) -> Any:
        record, output = run
        if not record.completed:
            raise ChaosError(f"the workload fails without any fault ({record.role} run): {record.error}")
        return output

    # running the workload -----------------------------------------------------------------------------
    def _run(self, role: str, index: int, begin: bool = False) -> tuple[RunRecord, Any]:
        self.signal.check()
        shared = "attempt" if role in ("fault", "recovery") else f"{role}-{index}"
        faulty = role == "fault" or (role == "recovery" and not self.exp.restart.withdraw_fault)
        ctx = ChaosContext(self.rt, role, self.run_dir / "artifacts" / shared, faulty=faulty, seed=self.exp.seed)
        self.rt.artifacts = ctx.artifacts
        self.contexts.append(ctx)
        self._group = f"sparkchaos-{self.id}-{role}-{index}"
        if self.spark is not None:
            sparkio.set_group(self.spark, self._group, f"sparkchaos {self.exp.name}: {role} run")
        output: Any = None
        error: BaseException | None = None
        started = utc_now()
        t0 = time.monotonic()
        try:
            if begin:
                self.rt.begin()
            output = self._materialize(invoke(self.workload, ctx), ctx, f"{role}-{index}")
        except ExperimentAborted:
            raise
        except Exception as exc:  # noqa: BLE001 - a failing workload is a result, not a framework error
            error = exc
        duration = time.monotonic() - t0
        self.signal.check()  # a cancelled job surfaces as an ordinary Spark error
        if isinstance(error, ChaosError):
            raise error  # misconfiguration of the experiment itself
        record = RunRecord(
            role=role, index=index, completed=error is None, duration_seconds=round(duration, 6), started_at=started,
            error_type=type(error).__name__ if error else None,
            error=redact_text(str(error), MAX_ERROR) if error else None,
            error_injected=self._injected(error) if error else None,
        )  # fmt: skip
        if self.spark is not None:
            record.spark, record.jobs = sparkio.group_metrics(self.spark, self._group)
        for view in ctx.views:
            self.spark.catalog.dropTempView(view)
        self.runs.append(record)
        return record, output

    def _injected(self, error: BaseException) -> bool:
        if is_simulated(error):
            return True
        # A crashed Python worker leaves no message of ours; the ledger shows that we ended it.
        crash = any(f.definition().get("kind") == "worker_crash" for f in self.exp.faults)
        return crash and "worker" in str(error).lower() and any(e["kind"] == "activated" for e in self.rt.events())

    def _materialize(self, output: Any, ctx: ChaosContext, label: str) -> Any:
        if isinstance(output, dict) and any(sparkio.is_dataframe(v) for v in output.values()):
            return {k: self._materialize(v, ctx, f"{label}-{i}") for i, (k, v) in enumerate(sorted(output.items()))}
        if not sparkio.is_dataframe(output):
            return output
        if not ctx.tasks_used and any(f.handles_tasks for f in self.exp.faults):
            output = ctx.tasks(output)
            ctx.tasks_used = False
        snap = sparkio.Snapshot(output, self.method, str(self.run_dir / "output" / label))
        self.snapshots.append(snap)
        return snap.df

    # measurements ---------------------------------------------------------------------------------------
    def _measure(self, fault: RunRecord, last: RunRecord, final: Any, report: ConsistencyReport | None) -> None:
        m, exp = self.metrics, self.exp
        events = self.rt.events()
        baseline = [r for r in self.runs if r.role == "baseline"]
        base = min(r.duration_seconds for r in baseline)
        m["job_completes"] = Metric(value=fault.completed)
        m["recovered"] = Metric(value=last.completed, note="" if self.exp.restart.max_restarts else "no restart configured")
        m["runtime_seconds"] = Metric(value=fault.duration_seconds, unit="s")
        m["baseline_runtime_seconds"] = Metric(value=base, unit="s", note=f"fastest of {len(baseline)} run(s)")
        m["runtime_increase"] = (
            Metric(value=round(fault.duration_seconds / base - 1, 4), unit="ratio")
            if fault.completed and base > 0
            else Metric(note="the baseline is too short to measure" if fault.completed else "the fault run did not complete")
        )
        m["activations"] = Metric(value=float(sum(e["kind"] == "activated" for e in events)))
        m["recovery_seconds"] = self._recovery(events, fault, last)
        if self.spark is not None:
            m["task_max_failures"] = Metric(value=float(sparkio.task_max_failures(self.spark)))
            for name, value in fault.spark.items():
                m[name] = Metric(value=value)
            for name in ("shuffle_read_bytes", "disk_spill_bytes", "memory_spill_bytes", "jvm_gc_ms", "failed_tasks"):
                values = [r.spark[name] for r in baseline if name in r.spark]
                m.setdefault(name, Metric(note="needs the Spark UI (spark.ui.enabled=true)"))
                m[f"baseline_{name}"] = Metric(value=min(values) if values else None)
            tasks, failed = fault.spark.get("tasks", 0), fault.spark.get("failed_tasks", 0)
            m["task_failure_rate"] = Metric(value=round(failed / (tasks + failed), 4) if tasks else None)
        self._output_metrics(report, last, final)

        reference = next(c for c in self.contexts if c.role == "baseline")
        for name, number in self.contexts[-1].metrics.items():
            m[f"custom.{name}"] = Metric(value=number)
        for name, number in reference.metrics.items():
            m[f"baseline_custom.{name}"] = Metric(value=number)
            m.setdefault(f"custom.{name}", Metric(note="reported by the baseline only"))
        run_calls = [c for c in self.contexts if c.role in ("fault", "recovery")]
        attempts = analyze_retries([a for c in run_calls for a in c.calls if a.operation != "boundary"])
        m["max_call_attempts"] = (
            Metric(value=float(attempts.max_attempts)) if attempts.series else Metric(note="the workload made no ctx.call")
        )
        effects: Counter[str] = sum((c.side_effects for c in run_calls), Counter())
        expected = reference.side_effects
        extra = sum(max(0, n - expected[k]) for k, n in effects.items())
        used = bool(effects or expected)
        m["duplicate_side_effects"] = Metric(value=float(extra) if used else None, note="" if used else "no ctx.side_effect")
        if exp.hypothesis.fails_with is not None:
            m["failed_as_expected"] = Metric(
                value=not fault.completed and exp.hypothesis.matches_failure(f"{fault.error_type}: {fault.error}")
            )

    def _output_metrics(self, report: ConsistencyReport | None, last: RunRecord, final: Any) -> None:
        m, hyp = self.metrics, self.exp.hypothesis
        names = {"schema_preserved": "schema_equal", "missing_rows": "missing_rows", "duplicate_rows": "duplicate_rows"}
        why = "" if last.completed else "the workload produced no output"
        for metric, attr in names.items():
            value = getattr(report, attr) if report else None
            m[metric] = Metric(value=float(value) if isinstance(value, int) and not isinstance(value, bool) else value, note=why)
        same = report.equivalent if report else None
        note = report.describe() if report else why
        if m["deterministic"].value is False:
            same, note = None, "two baseline runs already differ, so a difference proves nothing"
        m["output_equivalent"] = Metric(value=same, note=note)
        for name, check in hyp.checks.items():
            if not last.completed:
                m[f"check:{name}"] = Metric(note=why)
                continue
            try:
                m[f"check:{name}"] = Metric(value=bool(check(final)))
            except Exception as exc:  # noqa: BLE001 - a broken check must not count as pass or as fail
                m[f"check:{name}"] = Metric(note=redact_text(f"the check raised {type(exc).__name__}: {exc}", 500))

    def _recovery(self, events: list[dict[str, Any]], fault: RunRecord, last: RunRecord) -> Metric:
        """Seconds from the first activation to recovery, from recorded events only."""
        first = min((e["time"] for e in events if e["kind"] == "activated"), default=None)
        if first is None:
            return Metric(note="the fault was never activated")
        if not last.completed:
            return Metric(note="the workload did not recover")
        if not fault.completed:
            end = datetime.fromisoformat(last.started_at).timestamp() + last.duration_seconds
            return Metric(value=round(max(0.0, end - first), 3), unit="s", note="first activation to end of the restarted run")
        done = [e["time"] for e in events if e["kind"] == "recovered"]
        if not done:
            return Metric(note="nothing had to recover: the fault did not interrupt an operation that later succeeded")
        return Metric(value=round(max(0.0, max(done) - first), 3), unit="s", note="first activation to last recovered operation")

    # safety -----------------------------------------------------------------------------------------------
    def _observed(self, events: list[dict[str, Any]]) -> dict[str, int]:
        acted = [e for e in events if e["kind"] == "activated"]
        return {
            "partitions": len({(e["target"], e["partition"]) for e in acted if "partition" in e}),
            "services": len({e["target"] for e in acted if e["target"].startswith(("call:", "endpoint:"))}),
            "executors": len({x for e in acted for x in e.get("executors", [])}),
        }

    def _excess(self) -> str | None:
        for name, n in self._observed(self.rt.events()).items():
            if n > (allowed := getattr(self.plan.impact, name)):
                return f"observed impact ({n} {name}) exceeds the approved blast radius ({allowed})"
        return None

    def _cancel_jobs(self) -> None:
        if self.spark is not None and self._group:
            sparkio.cancel_group(self.spark, self._group)

    # cleanup ------------------------------------------------------------------------------------------------
    def _cleanup(self) -> CleanupReport:
        """Undo everything, verify each step and keep going when one step fails."""

        def attempt(action: CleanupAction, step: Callable[[], bool]) -> None:
            try:
                action.done, action.verified, action.error = True, step(), None
            except Exception as exc:  # noqa: BLE001 - recorded, and blocks further experiments
                action.error = redact_text(f"{type(exc).__name__}: {exc}", 500)
            self.store.save_action(self.id, action)

        self.rt.end()
        for fault in self.exp.faults:
            own = [a for a in self.rt.actions.values() if a.detail.get("fault") == fault.id]
            action = own[0] if own else CleanupAction(id=new_id("act"), kind="withdraw_fault", target=fault.id)
            self.rt.actions.setdefault((action.kind, action.target), action)

            def withdraw(f: Any = fault) -> bool:
                return self.rt.withdraw(f)

            attempt(action, withdraw)
        if self.snapshots:
            action = CleanupAction(
                id=new_id("act"), kind="release_checkpoint", target=f"{len(self.snapshots)} output snapshot(s)"
            )
            self.rt.actions[(action.kind, action.target)] = action
            attempt(action, lambda: all([s.release() for s in self.snapshots]))
        if self.spark is not None:
            sparkio.clear_group(self.spark)
        directory = self.rt.actions[("remove_dir", str(self.run_dir))]
        if self.keep_artifacts:
            directory.done = directory.verified = True
            directory.detail["kept"] = True
            self.store.save_action(self.id, directory)
        else:
            attempt(directory, lambda: remove_tree(self.run_dir))
        actions = list(self.rt.actions.values())
        return CleanupReport(complete=all(a.verified for a in actions), actions=actions)

    # result ---------------------------------------------------------------------------------------------------
    def _hypotheses(self, outcome: Phase, activated: bool) -> list[HypothesisResult]:
        results = [h.evaluate(self.metrics) for h in self.exp.hypothesis.hypotheses()]
        why = None
        if outcome is not P.COMPLETED and "job_completes" not in self.metrics:
            why = f"the experiment ended early: {self.reason}"
            return [r.model_copy(update={"outcome": Outcome.NOT_EVALUATED, "observed": "-", "reason": why}) for r in results]
        if not activated:
            why = "the fault never acted, so this value says nothing about resilience"
            return [r.model_copy(update={"outcome": Outcome.INCONCLUSIVE, "reason": why}) for r in results]
        return results

    def _result(
        self, outcome: Phase, events: list[dict[str, Any]], cleanup: CleanupReport, report: ConsistencyReport | None
    ) -> ExperimentResult:
        activated = any(e["kind"] == "activated" for e in events)
        hypotheses = self._hypotheses(outcome, activated)
        final = verdict(hypotheses) if outcome in (P.COMPLETED, P.CLEANUP_REQUIRED) and not self.reason else Verdict.INCONCLUSIVE
        attempts = [c for c in self.contexts if c.role in ("fault", "recovery")]
        calls = [a for c in attempts for a in c.calls]
        if self.rt.dropped:
            self.limitations.append(f"{self.rt.dropped} event(s) were dropped after the limit was reached")
        fault_run = next((r for r in self.runs if r.role == "fault"), None)
        versions = {"wisen-sparkchaos": __version__, "python": platform.python_version()}
        if self.spark is not None:
            versions["spark"] = self.spark.version
        result = ExperimentResult(
            id=self.id, name=self.exp.name, campaign_id=self.campaign_id, verdict=final, phase=outcome, reason=self.reason,
            started_at=self.started, finished_at=utc_now(), environment=self.plan.environment, versions=versions,
            definition=self.exp.definition(), plan_fingerprint=self.plan.fingerprint,
            approval=self.approval.model_dump() if self.approval else None,
            blast_radius_planned=self.plan.impact, blast_radius_observed=self._observed(events),
            safety_checks=[c.model_dump() for c in self.plan.checks],
            fault_fidelity=[
                {"fault": f.id, "type": f.type, "category": f.fault_category().value, "mechanism": f.mechanism, "fidelity": f.fidelity}
                for f in self.exp.faults
            ],
            resilience_categories=sorted({c.value for f in self.exp.faults for c in f.categories()}),
            transitions=self.transitions, runs=self.runs, metrics=self.metrics, hypotheses=hypotheses, consistency=report,
            calls=calls, retries=analyze_retries([c for c in calls if c.operation != "boundary"]) if calls else None,
            checkpoints=attempts[-1].checkpoints if attempts else {},
            recovery_point=attempts[-1].recovery_point if attempts else None,
            failure_time=next((e["time"] for e in events if e["kind"] == "activated"), None) if fault_run else None,
            events=[redact(e) for e in events], cleanup=cleanup, tags=self.exp.tags,
            limitations=sorted({*self.limitations, *self.rt.notes, *(x for f in self.exp.faults for x in f.limitations)}),
        )  # fmt: skip
        result.evidence = self._evidence(result)
        result.findings, skipped = diagnose(result)
        if skipped:
            result.limitations.append(f"rules without enough evidence: {', '.join(skipped)}")
        return result

    def _evidence(self, r: ExperimentResult) -> list[Evidence]:
        out: list[Evidence] = []

        def add(kind: SourceType, source: str, component: str, summary: str, attrs: dict[str, Any], at: float | None = None,
                fault: str | None = None) -> None:  # fmt: skip
            attrs = redact(attrs)
            out.append(
                Evidence(
                    id=f"ev-{r.id[4:]}-{len(out):04d}",
                    experiment_id=r.id,
                    fault_id=fault,
                    source_type=kind,
                    source=source,
                    collected_at=r.finished_at,
                    event_time=iso(at) if at else None,
                    component=component,
                    summary=redact_text(summary, 500),
                    attributes=attrs,
                    sha256=fingerprint([component, summary, attrs]),
                )
            )

        for e in r.events[:1000]:
            kind = SourceType.INJECTED if e["kind"] in ("activated", "withdrawn") else SourceType.OBSERVED
            attrs = {k: v for k, v in e.items() if k not in ("time", "fault_id")}
            add(kind, "fault ledger", "faults", f"{e['kind']}: {e['target']}", attrs, e["time"], e.get("fault_id"))
        for run in r.runs:
            state = "completed" if run.completed else f"failed with {run.error_type}"
            add(SourceType.OBSERVED, "experiment controller", f"run:{run.role}", f"{run.role} run {run.index} {state}",
                run.model_dump(exclude={"jobs"}))  # fmt: skip
        for h in r.hypotheses:
            add(SourceType.OBSERVED, "hypothesis evaluation", "hypotheses", f"{h.name}: {h.outcome}", h.model_dump(mode="json"))
        if r.consistency:
            add(SourceType.OBSERVED, "output validation", "output", r.consistency.describe(), r.consistency.model_dump())
        for a in r.cleanup.actions:
            add(
                SourceType.OBSERVED,
                "cleanup verification",
                "cleanup",
                f"{a.kind} {a.target}: verified={a.verified}",
                a.model_dump(),
            )
        return out


def remove_tree(path: Path) -> bool:
    """Delete a run directory. Retries briefly because Windows may still hold files that Spark just closed."""
    for pause in (0, 0.2, 0.5, 1.0, 2.0):
        time.sleep(pause)
        shutil.rmtree(path, ignore_errors=True)
        if not path.exists():
            return True
    return False
