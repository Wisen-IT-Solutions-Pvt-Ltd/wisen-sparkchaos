"""Diagnostic rules over finished results.

A rule names the metrics it needs. When one of them was not measured the rule is reported as not evaluated,
so silence is never mistaken for health.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .models import Finding, Outcome, Phase, ResilienceCategory, Severity
from .utils import human

if TYPE_CHECKING:
    from .results import ExperimentResult

R, S = ResilienceCategory, Severity


@dataclass(frozen=True)
class Rule:
    id: str
    name: str
    category: ResilienceCategory | None
    severity: Severity
    condition: Callable[[Facts], bool]
    message: Callable[[Facts], str]
    impact: str
    remediation: str
    validation: str
    needs: tuple[str, ...] = ()
    confidence: str = "high"


class Facts:
    """Convenient, read-only access to one result."""

    def __init__(self, result: ExperimentResult) -> None:
        self.r = result
        self.faults: list[dict[str, Any]] = result.definition["faults"]
        self.types = {f["type"] for f in self.faults}
        self.retry = result.retries
        self.kinds = [e["kind"] for e in result.events]

    def value(self, name: str) -> float:
        m = self.r.metrics.get(name)
        return float(m.value) if m is not None and m.value is not None else 0.0

    def has(self, name: str) -> bool:
        m = self.r.metrics.get(name)
        return m is not None and m.value is not None

    def true(self, name: str) -> bool:
        return self.has(name) and self.value(name) == 1.0

    def false(self, name: str) -> bool:
        return self.has(name) and self.value(name) == 0.0

    def run(self, role: str) -> Any:
        found = [x for x in self.r.runs if x.role == role]
        return found[-1] if found else None

    @property
    def activated(self) -> bool:
        return "activated" in self.kinds

    @property
    def task_fault(self) -> bool:
        return bool(self.types & {"task_failure", "executor_loss", "udf"})

    def retry_names(self, attr: str) -> list[str]:
        return list(getattr(self.retry, attr)) if self.retry else []

    def hypothesis(self, metric: str, outcome: Outcome) -> bool:
        return any(h.metric == metric and h.outcome is outcome for h in self.r.hypotheses)


_RULES: dict[str, Rule] = {}


def register_rule(rule: Rule) -> Rule:
    if rule.id in _RULES:
        raise ValueError(f"rule {rule.id} is already registered")
    _RULES[rule.id] = rule
    return rule


def all_rules() -> list[Rule]:
    return [_RULES[k] for k in sorted(_RULES)]


def _r(*args: Any, **kwargs: Any) -> None:
    register_rule(Rule(*args, **kwargs))


def diagnose(result: ExperimentResult) -> tuple[list[Finding], list[str]]:
    """Return findings (most severe first) and the identifiers of rules that lacked evidence."""
    facts = Facts(result)
    findings: list[Finding] = []
    skipped: list[str] = []
    for rule in all_rules():
        if not all(facts.has(n) for n in rule.needs):
            skipped.append(rule.id)
            continue
        if rule.condition(facts):
            findings.append(
                Finding(
                    rule_id=rule.id,
                    name=rule.name,
                    category=rule.category,
                    severity=rule.severity,
                    confidence=rule.confidence,
                    message=rule.message(facts),
                    impact=rule.impact,
                    remediation=rule.remediation,
                    validation=rule.validation,
                    experiment_ids=[result.id],
                    evidence=[e.id for e in result.evidence if e.component in ("hypotheses", "faults")][:5],
                )
            )
    order = list(Severity)
    return sorted(findings, key=lambda f: (order.index(f.severity), f.rule_id)), skipped


def _worker_exit(f: Facts) -> bool:
    run = f.run("fault")
    return bool(run and run.error and "worker exited unexpectedly" in run.error.lower())


# fmt: off
# --- recovery ---------------------------------------------------------------------------------------
_r("REC001", "Workload did not survive the fault", R.TASK_RETRY, S.CRITICAL,
   lambda f: f.false("job_completes") and f.false("recovered") and bool(f.run("fault").error_injected),
   lambda f: f"the fault run failed with the injected error and no restart succeeded ({f.run('fault').error_type})",
   "One occurrence of this failure stops the pipeline until someone steps in.",
   "Handle the error where it occurs, or let the scheduler restart the job (RestartPolicy in the experiment).",
   "Repeat the experiment and expect job_completes or recovers to pass.", needs=("job_completes", "recovered"))
_r("REC002", "Recovery needed a full restart", R.DRIVER, S.MEDIUM,
   lambda f: f.false("job_completes") and f.true("recovered"),
   lambda f: f"the fault run failed; restart {len([x for x in f.r.runs if x.role == 'recovery'])} succeeded",
   "All finished work is repeated, and recovery takes at least one full run.",
   "Retry the failing step, or persist intermediate results so that a restart resumes (ctx.checkpoint).",
   "Compare recovery_seconds before and after.", needs=("job_completes", "recovered"))
_r("REC003", "Unexpected error during the fault run", None, S.HIGH,
   lambda f: bool((run := f.run("fault")) and not run.completed and run.error_injected is False),
   lambda f: f"the fault run failed with an error that was not injected: {f.run('fault').error_type}",
   "The failure path itself is broken, or the workload is flaky.",
   "Read the recorded error. If it follows from the fault, fix the handler; otherwise stabilize the workload first.",
   "Run the workload several times without a fault (baseline_runs=5).", confidence="medium")
_r("REC004", "Restart also failed", R.DRIVER, S.CRITICAL,
   lambda f: any(x.role == "recovery" and not x.completed for x in f.r.runs) and f.false("recovered"),
   lambda f: f"the last restart failed with {f.run('recovery').error_type}",
   "State left behind by the failed attempt may block every later attempt.",
   "Make the job re-runnable: overwrite or clean partial output and validate checkpoints before use.",
   "Repeat the experiment with recovers=True.", needs=("recovered",))
_r("REC005", "Recovery took longer than allowed", None, S.HIGH,
   lambda f: f.hypothesis("recovery_seconds", Outcome.FAILED),
   lambda f: f"recovery took {human(f.value('recovery_seconds'))} s",
   "The recovery time objective is not met.",
   "Look at the runs table: long restarts call for checkpoints, long pauses for shorter backoff.",
   "Repeat the experiment at least three times and compare the slowest run.", needs=("recovery_seconds",))
_r("REC006", "Large recovery overhead", None, S.MEDIUM,
   lambda f: f.value("runtime_increase") > 1.0 and f.value("runtime_seconds") - f.value("baseline_runtime_seconds") > 5,
   lambda f: f"the fault run took {human(1 + f.value('runtime_increase'))} times as long as the baseline",
   "One fault more than doubles the run time.",
   "Reduce repeated work: smaller partitions, earlier materialization, or shorter backoff.",
   "Compare runtime_increase after the change.", needs=("runtime_increase",), confidence="medium")
# --- Spark tasks and stages ---------------------------------------------------------------------------
_r("TSK001", "Session does not retry tasks", R.TASK_RETRY, S.HIGH,
   lambda f: f.value("task_max_failures") == 1 and f.task_fault and f.false("job_completes"),
   lambda f: f"master {f.r.environment.master} allows a single attempt per task",
   "The result describes local[N], not the retry behaviour of a cluster.",
   "Create the test session with local[N,4], which allows four attempts as a cluster does by default.",
   "Repeat the experiment on a local[2,4] session.", needs=("task_max_failures", "job_completes"))
_r("TSK002", "Task retries exhausted", R.TASK_RETRY, S.HIGH,
   lambda f: f.value("task_max_failures") > 1 and f.task_fault and f.false("job_completes")
   and f.value("failed_tasks") >= f.value("task_max_failures"),
   lambda f: f"{human(f.value('failed_tasks'))} failed attempts reached spark.task.maxFailures="
   f"{human(f.value('task_max_failures'))}",
   "Spark gives up on the job after the last allowed attempt.",
   "For errors that depend on the data, handle bad records in the task. More attempts only help with transient errors.",
   "Repeat with failure_mode='transient' and with 'persistent' to separate both cases.",
   needs=("task_max_failures", "failed_tasks", "job_completes"))
_r("TSK003", "High task failure rate", R.TASK_RETRY, S.MEDIUM,
   lambda f: f.value("task_failure_rate") > 0.2 and f.true("job_completes") and f.value("tasks") >= 10,
   lambda f: f"{f.value('task_failure_rate'):.0%} of task attempts failed although the job completed",
   "Retries hide a problem that costs run time and may exhaust the attempts under load.",
   "Alert on failed task attempts, not only on failed jobs.",
   "Check failed_tasks in the next run.", needs=("task_failure_rate",))
_r("TSK004", "Fault was amplified", R.TASK_RETRY, S.MEDIUM,
   lambda f: f.task_fault and f.value("activations") > 0 and f.value("jobs") >= 3
   and f.value("activations") >= 3 * max(1, int(f.faults[0].get("max_failures", 1)))
   and f.faults[0].get("failure_mode", "transient") == "transient",
   lambda f: f"a transient fault was met {human(f.value('activations'))} times because {human(f.value('jobs'))} jobs "
   "recompute the instrumented dataset",
   "Every action recomputes the same lineage, so every action is exposed to the same failure.",
   "Cache or checkpoint datasets that several actions use.",
   "The number of activations should drop to one per task.", needs=("activations", "jobs"), confidence="medium")
_r("TSK005", "Python worker crash ended the job", R.TASK_RETRY, S.HIGH,
   lambda f: f.false("job_completes") and _worker_exit(f),
   lambda f: "Spark reported that a Python worker exited unexpectedly and the job failed",
   "Native crashes and memory kills of Python workers have the same effect in production.",
   "Allow several task attempts, and limit Python worker memory with spark.executor.pyspark.memory.",
   "Repeat with kind='worker_crash' on a session that retries tasks.", needs=("job_completes",))
_r("STG001", "Stage was recomputed", R.STAGE, S.LOW,
   lambda f: f.value("stage_retries") > 0,
   lambda f: f"{human(f.value('stage_retries'))} stage attempt(s) were repeated",
   "Lost shuffle output is computed again, which costs time in long lineages.",
   "Consider executor decommissioning or an external shuffle service if this is frequent.",
   "Compare stage_retries and runtime_increase.", needs=("stage_retries",))
_r("EXE001", "Executor was not replaced", R.EXECUTOR, S.CRITICAL,
   lambda f: any(x["type"] == "executor_loss" and x.get("mode") == "infrastructure" for x in f.faults)
   and f.activated and "recovered" not in f.kinds,
   lambda f: "no replacement executor registered before the wait ended",
   "The application continues with less capacity, or not at all.",
   "Check cluster capacity and the resource manager's executor launch errors.",
   "Repeat the experiment and look for a recovered event.")
_r("SHF001", "Spill to disk appeared under the fault", R.SHUFFLE, S.MEDIUM,
   lambda f: f.value("disk_spill_bytes") > 1_000_000 and f.value("baseline_disk_spill_bytes") == 0,
   lambda f: f"{f.value('disk_spill_bytes') / 1e6:.1f} MB spilled; the baseline did not spill",
   "The largest partition no longer fits in execution memory.",
   "Enable adaptive skew joins, salt the hot key, or raise the number of shuffle partitions.",
   "Compare disk_spill_bytes.", needs=("disk_spill_bytes", "baseline_disk_spill_bytes"))
_r("SHF002", "Skew slowed the job down", R.SHUFFLE, S.MEDIUM,
   lambda f: "data_skew" in f.types and f.value("runtime_increase") > 0.5
   and f.value("runtime_seconds") - f.value("baseline_runtime_seconds") > 1,
   lambda f: f"run time rose by {f.value('runtime_increase'):.0%} with the same number of input rows",
   "A change in key distribution alone can break a schedule.",
   "Use adaptive execution with skew join handling, broadcast the small side, or salt the key.",
   "Search for the breaking point with find_tolerance on 'intensity'.", needs=("runtime_increase",),
   confidence="medium")
# --- data -------------------------------------------------------------------------------------------
_r("DAT001", "Output lost rows", R.CONSISTENCY, S.CRITICAL,
   lambda f: f.value("missing_rows") > 0 and not f.types & {"data_corruption", "data_skew", "schema_drift", "sql_view"},
   lambda f: f"{human(f.value('missing_rows'))} baseline row(s) are missing after the fault",
   "The job reports success with incomplete data.",
   "Look for swallowed exceptions and partial writes. Publish output atomically.",
   "Repeat with output_equivalent=True.", needs=("missing_rows",))
_r("DAT002", "Output contains duplicates", R.IDEMPOTENCY, S.CRITICAL,
   lambda f: f.value("duplicate_rows") > 0 and "duplicate_records" not in str(f.faults),
   lambda f: f"{human(f.value('duplicate_rows'))} extra cop(ies) of baseline rows appeared",
   "Work was applied twice. Totals computed from this output are too high.",
   "Make the write idempotent: overwrite by partition, MERGE by key, or track batch identifiers.",
   "Repeat with max_duplicate_rows=0.", needs=("duplicate_rows",))
_r("DAT003", "Bad input was accepted silently", R.DATA_QUALITY, S.HIGH,
   lambda f: bool(f.types & {"data_corruption", "udf", "sql_view"}) and f.true("job_completes")
   and f.false("output_equivalent") and f.activated and not f.r.definition["hypothesis"].get("checks"),
   lambda f: "corrupted input changed the output, the job completed, and no output check is defined",
   "Wrong data reaches consumers and nothing raises an alarm.",
   "Validate inputs, quarantine bad rows, or fail the job. State the rule as a check in the hypothesis.",
   "Expect fails_with='...' or add checks={...}.", needs=("job_completes", "output_equivalent"))
_r("DAT004", "Workload is not deterministic", R.CONSISTENCY, S.MEDIUM,
   lambda f: f.false("deterministic"),
   lambda f: "two baseline runs without any fault gave different outputs",
   "Output comparison cannot tell a fault effect from normal variation.",
   "Remove current timestamps, unseeded rand() and order-dependent functions, or ignore those columns.",
   "deterministic should be true in the next result.", needs=("deterministic",))
_r("DAT005", "Output schema changed", R.SCHEMA, S.HIGH,
   lambda f: f.false("schema_preserved"),
   lambda f: "; ".join(f.r.consistency.schema_differences[:3]) if f.r.consistency else "the output schema changed",
   "Consumers of the output may fail or misread columns.",
   "Select and cast the output columns explicitly instead of passing input columns through.",
   "Repeat with schema_preserved=True.", needs=("schema_preserved",))
_r("DAT006", "Schema drift was tolerated", R.SCHEMA, S.INFO,
   lambda f: "schema_drift" in f.types and f.true("job_completes") and f.true("output_equivalent"),
   lambda f: "the output is unchanged although the input schema drifted",
   "None: the workload does not depend on the changed columns or reads them safely.",
   "No action needed.", "Not needed.", needs=("job_completes", "output_equivalent"))
_r("DAT007", "Failure expectation was not met", R.DATA_QUALITY, S.HIGH,
   lambda f: f.false("failed_as_expected"),
   lambda f: "the workload was expected to stop with a matching error and did not",
   "The guard that should reject this input does not work.",
   "Check the validation step and the pattern in fails_with.",
   "Repeat the experiment.", needs=("failed_as_expected",))
_r("DAT008", "Numeric comparison used a tolerance", R.CONSISTENCY, S.INFO,
   lambda f: bool(f.r.consistency and not f.r.consistency.exact and f.r.consistency.equivalent),
   lambda f: "outputs match within a tolerance or by hash, not exactly",
   "Small or very unlikely differences remain possible.",
   "Use method='exact' where the output is deterministic.", "Not needed.")
# --- calls and retries --------------------------------------------------------------------------------
_r("RTY001", "Failed call was not retried", R.DEPENDENCY, S.HIGH,
   lambda f: f.false("job_completes") and bool(f.retry_names("unretried_failures"))
   and bool(f.types & {"service", "storage"}) and not any(c.permanent for c in f.r.calls),
   lambda f: f"no second attempt for {', '.join(f.retry_names('unretried_failures'))}",
   "A single transient error stops the pipeline.",
   "Retry transient errors with bounded exponential backoff (wisen_sparkchaos.RetryPolicy or your client's own).",
   "Repeat with failures=1 and expect job_completes.", needs=("job_completes",))
_r("RTY002", "Permanent error was retried", R.DEPENDENCY, S.MEDIUM,
   lambda f: bool(f.retry_names("permanent_retried")),
   lambda f: f"errors that cannot succeed on retry were repeated: {', '.join(f.retry_names('permanent_retried'))}",
   "Failure is reported late, and authentication retries can lock an account.",
   "Retry only timeouts, connection errors, 429 and 5xx.",
   "Repeat with mode='auth_failure' and expect max_call_attempts=1.")
_r("RTY003", "Retries without a pause", R.DEPENDENCY, S.MEDIUM,
   lambda f: bool(f.retry_names("no_backoff")),
   lambda f: f"attempts followed each other immediately: {', '.join(f.retry_names('no_backoff'))}",
   "Many jobs that retry at once keep an overloaded service down (a retry storm).",
   "Add exponential backoff with jitter.", "The backoff of the series should be 'growing'.")
_r("RTY004", "Constant retry interval", R.DEPENDENCY, S.LOW,
   lambda f: any(s.backoff == "constant" and s.attempts >= 4 for s in (f.retry.series if f.retry else [])),
   lambda f: "the pause between attempts does not grow",
   "Clients that failed together retry together.",
   "Use a multiplier above 1 and jitter.", "The backoff of the series should be 'growing'.")
_r("RTY005", "Retries exhausted", R.DEPENDENCY, S.HIGH,
   lambda f: bool(f.retry_names("exhausted")),
   lambda f: f"all attempts failed for {', '.join(f.retry_names('exhausted'))}",
   "The retry window is shorter than the outage.",
   "Extend the window, add a fallback, or let the scheduler restart the job later.",
   "Find the longest survivable outage with find_tolerance on 'failures'.")
_r("RTY006", "Excessive number of attempts", R.DEPENDENCY, S.MEDIUM,
   lambda f: bool(f.retry and f.retry.max_attempts > 10),
   lambda f: f"one operation was attempted {f.retry.max_attempts if f.retry else 0} times",
   "Load on the failing service is multiplied.",
   "Limit the attempts or the total retry time.", "Set max_call_attempts in the hypothesis.")
_r("IDM001", "Side effect was repeated", R.IDEMPOTENCY, S.CRITICAL,
   lambda f: f.value("duplicate_side_effects") > 0,
   lambda f: f"{human(f.value('duplicate_side_effects'))} external effect(s) happened more often than in the baseline",
   "Customers may be charged or notified twice.",
   "Send an idempotency key with the request, or record completed effects before retrying.",
   "Repeat with max_duplicate_side_effects=0.", needs=("duplicate_side_effects",))
_r("SVC001", "Fault was absorbed", R.DEPENDENCY, S.INFO,
   lambda f: bool(f.types & {"service", "storage"}) and f.true("job_completes") and f.true("output_equivalent")
   and f.activated and f.value("duplicate_side_effects") == 0,
   lambda f: "the dependency failed and the output is still equivalent",
   "None.", "No action needed.", "Not needed.", needs=("job_completes", "output_equivalent"))
# --- checkpoints ----------------------------------------------------------------------------------------
_r("CHK001", "Damaged checkpoint broke recovery", R.CHECKPOINT, S.CRITICAL,
   lambda f: any(x["type"] == "checkpoint" and x.get("mode", "missing") != "intact" for x in f.faults)
   and f.activated and f.false("recovered"),
   lambda f: "the restart failed after the artifact was damaged",
   "An interrupted checkpoint write can block every later run.",
   "Write a completion marker last, validate the artifact before use and rebuild it when invalid.",
   "Repeat with the modes missing, truncated and incomplete.", needs=("recovered",))
_r("CHK002", "Intact checkpoint was not reused", R.CHECKPOINT, S.MEDIUM,
   lambda f: any(x["type"] == "checkpoint" and x.get("mode") == "intact" for x in f.faults)
   and f.true("recovered") and bool(f.r.checkpoints) and "reused" not in f.r.checkpoints.values(),
   lambda f: "the restart rebuilt a checkpoint that was still valid",
   "Restarts take as long as a full run.",
   "Check that the restart looks in the same place as the interrupted attempt.",
   "ctx.checkpoint should report 'reused'.", needs=("recovered",))
_r("CHK003", "Interruption without checkpoints", R.CHECKPOINT, S.LOW,
   lambda f: "interruption" in f.types and f.true("recovered") and f.false("job_completes") and not f.r.checkpoints
   and f.value("baseline_runtime_seconds") > 60,
   lambda f: "a restart repeats the whole run because nothing is persisted on the way",
   "Recovery time grows with the length of the job.",
   "Persist expensive intermediate results.", "Compare recovery_seconds.",
   needs=("recovered", "job_completes"), confidence="medium")
# --- experiment quality -----------------------------------------------------------------------------------
_r("EXP001", "Fault never acted", None, S.HIGH,
   lambda f: f.r.phase is not Phase.ABORTED and f.run("fault") is not None and not f.activated,
   lambda f: "no activation was recorded, so the experiment says nothing about resilience",
   "A passing run would only show that nothing happened.",
   "Check the names used in ctx.source, ctx.call, ctx.tasks and ctx.boundary, the partition number and the schedule.",
   "The activations metric should be above zero.")
_r("EXP002", "Cleanup is incomplete", None, S.CRITICAL,
   lambda f: not f.r.cleanup.complete,
   lambda f: "; ".join(f.r.cleanup.checklist()[:3]),
   "Leftovers can affect later runs. New experiments in this store are blocked.",
   "Work through the checklist, then run `sparkchaos experiments cleanup`.",
   "The cleanup report should be complete.")
_r("EXP003", "Observed impact exceeded the plan", None, S.CRITICAL,
   lambda f: "exceeds the approved" in f.r.reason,
   lambda f: f.r.reason,
   "The approved blast radius did not hold.",
   "Find out why the fault reached more targets before running it again.",
   "Compare planned and observed blast radius.")
_r("EXP004", "Hypotheses without measurements", None, S.MEDIUM,
   lambda f: f.activated and any(h.outcome in (Outcome.INCONCLUSIVE, Outcome.UNSUPPORTED) for h in f.r.hypotheses),
   lambda f: "no value for " + ", ".join(
       h.metric for h in f.r.hypotheses if h.outcome in (Outcome.INCONCLUSIVE, Outcome.UNSUPPORTED)),
   "The verdict stays inconclusive.",
   "Read the reason next to each hypothesis, and drop expectations that do not apply to this fault.",
   "Every hypothesis should pass or fail.")
_r("EXP005", "Runtime hypothesis rests on very short runs", None, S.LOW,
   lambda f: any(h.metric == "runtime_increase" for h in f.r.hypotheses) and f.value("baseline_runtime_seconds") < 1,
   lambda f: f"the baseline took {human(f.value('baseline_runtime_seconds'))} s, where scheduling noise dominates",
   "Relative run times of short jobs vary a lot.",
   "Use more input data or more baseline runs.", "Repeat the experiment and compare the values.",
   needs=("baseline_runtime_seconds",))
_r("EXP006", "Workload left cached data behind", None, S.LOW,
   lambda f: f.value("leaked_cached_rdds") > 0,
   lambda f: f"{human(f.value('leaked_cached_rdds'))} cached dataset(s) remained after the baseline",
   "The fault run may read cached results instead of computing them, which hides failures.",
   "Call unpersist() at the end of the workload.", "leaked_cached_rdds should be zero.",
   needs=("leaked_cached_rdds",), confidence="medium")
_r("EXP007", "Failure was caused by the experiment's own policy", None, S.INFO,
   lambda f: f.r.phase is Phase.ABORTED,
   lambda f: f"the experiment was aborted: {f.r.reason}",
   "The result is not a resilience statement.", "Adjust the timeout or the limits if the abort was not intended.",
   "The phase should be completed.")
_r("OBS001", "Spark byte metrics are not available", R.OBSERVABILITY, S.LOW,
   lambda f: f.r.environment.master is not None and f.has("failed_tasks") and not f.has("shuffle_read_bytes"),
   lambda f: "the Spark UI is disabled, so spill, shuffle and GC values are missing",
   "Rules about spill and shuffle cannot be evaluated.",
   "Set spark.ui.enabled=true for the test session.", "disk_spill_bytes should be measured.")

# fmt: on

__all__ = ["Facts", "Rule", "all_rules", "diagnose", "register_rule"]
