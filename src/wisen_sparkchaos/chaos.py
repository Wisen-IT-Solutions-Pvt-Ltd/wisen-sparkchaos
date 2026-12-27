"""The public entry point: plan, approve, run, compare and score experiments."""

from __future__ import annotations

import getpass
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .campaign import Campaign, load_campaign_file
from .comparison import ComparisonReport, compare_experiments
from .config import ChaosConfig
from .consistency import ConsistencyReport, compare
from .engine import Execution, remove_tree
from .exceptions import ApprovalError, ChaosError, ConfigurationError, PlanError
from .experiment import Approval, Experiment, LoadedExperiment, Plan, load_experiment
from .models import CheckResult, CleanupReport, Model, Phase
from .recovery import RecoveryObjectives, RecoveryReport, evaluate_recovery
from .results import ExperimentResult
from .runtime import AbortSignal
from .safety import BlastRadius, Environment, SafetyPolicy, admin_policy, evaluate, require
from .scoring import ResilienceScore, Risk, assess_risks, score
from .store import Store
from .utils import new_id


class ToleranceReport(Model):
    """The bracket found by :meth:`SparkChaos.find_tolerance`."""

    parameter: str
    survives: float | None
    fails: float | None
    tried: list[tuple[float, str]]
    note: str = ""


class SparkChaos:
    """Plans and runs experiments against one SparkSession, or without Spark for plain Python workloads."""

    def __init__(
        self,
        spark: Any = None,
        environment: str | None = None,
        safety_policy: SafetyPolicy | None = None,
        *,
        config: ChaosConfig | None = None,
        store: Store | str | Path | None = None,
        planned_master: str | None = None,
    ) -> None:
        self.config = config or ChaosConfig()
        self.spark = spark
        self._production = self.config.environment.production
        self._env_name = environment or self.config.environment.name
        self._planned_master = planned_master if spark is None else None
        self.environment = self._identify()
        # The strictest value of configuration, argument and administrator policy wins.
        self.policy = self.config.safety if safety_policy is None else safety_policy
        if config is not None and safety_policy is not None:
            self.policy = config.safety.tightened_by(safety_policy)
        self.store = store if isinstance(store, Store) else Store(store or self.config.store)
        self._endpoints: dict[str, Any] = {}
        self._listeners: list[Callable[[str, Phase, str], None]] = []
        self._signals: dict[str, AbortSignal] = {}

    def _identify(self) -> Environment:
        return Environment.identify(self._env_name, self.spark, self._production, self._planned_master)

    def register_endpoint(self, name: str, controller: Any) -> None:
        """Make a :class:`ChaosProxy` or Toxiproxy controller available to :class:`NetworkFault`."""
        for method in ("apply", "clear", "is_clear"):
            if not callable(getattr(controller, method, None)):
                raise ConfigurationError(f"a network controller needs a {method}() method")
        self._endpoints[name] = controller

    def on_transition(self, listener: Callable[[str, Phase, str], None]) -> None:
        """Call ``listener(experiment_id, phase, reason)`` at each lifecycle step."""
        self._listeners.append(listener)

    # planning -----------------------------------------------------------------------------------------
    def effective_policy(self, experiment: Experiment) -> SafetyPolicy:
        policy = self.policy.tightened_by(admin_policy())
        return policy.merged_with_overrides(experiment.safety)

    def plan(self, experiment: Experiment | str | Path, *, save: bool = True) -> Plan:
        """Compute targets, blast radius and safety checks. Nothing is executed or changed."""
        exp = load_experiment(experiment).experiment if isinstance(experiment, (str, Path)) else experiment
        policy = self.effective_policy(exp)
        env = self._identify()
        impact = BlastRadius.combine(f.impact() for f in exp.faults)
        checks = evaluate(policy, env, exp.faults, impact, exp.timeout_seconds)
        for fault in exp.faults:
            if fault.type == "network":
                name = getattr(fault, "endpoint", "")
                ok = name in self._endpoints
                checks.append(CheckResult(id="endpoint-registered", passed=ok, message=f"endpoint {name!r} is registered"))
        plan = Plan(exp, env, policy, checks, self._warnings(exp), impact)
        if save:
            self.store.save_plan(plan.id, plan.fingerprint, plan.expires_at, plan.to_dict())
        return plan

    def _warnings(self, exp: Experiment) -> list[str]:
        out = []
        if self.spark is not None:
            from .sparkio import task_max_failures

            attempts = task_max_failures(self.spark)
            failing = any(f.handles_tasks or f.type == "udf" for f in exp.faults)
            if attempts == 1 and failing:
                out.append(
                    "this session gives each task one attempt (local[N]); Spark's retry can only be observed with "
                    "local[N,4] or a cluster"
                )
        if exp.baseline_runs == 1:
            out.append("one baseline run includes JVM warm-up and cannot reveal a non-deterministic workload")
        return out

    # approval and execution -------------------------------------------------------------------------------
    def approve(self, plan: Plan, approver: str | None = None, *, confirm_environment: str | None = None) -> Approval:
        """Approve exactly this plan. Faults that load the machine or kill executors need ``confirm_environment``."""
        require(plan.checks)
        sensitive = plan.impact.executors or plan.impact.cpu_workers or plan.impact.memory_mb or plan.impact.storage_mb
        if sensitive and confirm_environment != plan.environment.name:
            raise ApprovalError(
                f"this plan affects real resources; pass confirm_environment={plan.environment.name!r} to approve it"
            )
        approval = Approval(
            plan_id=plan.id, fingerprint=plan.fingerprint, approver=approver or _user(), approved_at=time.time(),
            expires_at=plan.expires_at, environment=plan.environment.name,
        )  # fmt: skip
        self.store.audit("plan_approved", plan.id, f"{approval.approver} {plan.fingerprint}")
        return approval

    def execute(self, plan: Plan, approved: bool | Approval = False, *, campaign_id: str | None = None) -> ExperimentResult:
        """Run an approved plan once.

        ``approved=True`` approves this plan on the spot. It replaces the approval step only: all safety checks
        run again here, against the policy and the session as they are now.
        """
        if plan.compute_fingerprint() != plan.fingerprint:
            raise PlanError("the plan or its workload changed after planning; create a new plan")
        if time.time() > plan.expires_at:
            raise PlanError("the plan has expired; create a new plan")
        if self._planned_master is not None:
            raise PlanError("this SparkChaos only plans; create one with a SparkSession to execute")
        current = self._identify()
        if current != plan.environment:
            raise PlanError("the plan was made for a different session or environment")
        policy = self.effective_policy(plan.experiment)
        checks = evaluate(policy, current, plan.experiment.faults, plan.impact, plan.experiment.timeout_seconds)
        failed = [c for c in [*checks, *plan.checks] if not c.passed]
        if failed:
            self.store.audit("plan_rejected", plan.id, "; ".join(c.id for c in failed))
            require(failed)
        approval = None
        if isinstance(approved, Approval):
            approval = approved
            if approval.plan_id != plan.id or approval.fingerprint != plan.fingerprint:
                raise ApprovalError("the approval belongs to a different plan")
            if time.time() > approval.expires_at:
                raise ApprovalError("the approval has expired")
        elif approved:
            approval = self.approve(plan)
        elif policy.require_approval:
            raise ApprovalError("the plan is not approved: pass approved=True or an Approval from approve(plan)")
        exp = plan.experiment
        exp.resolve_workload()
        self.store.use_plan(plan.id)
        exp_id = new_id("exp")
        self.store.begin(exp_id, exp.name, current.name, exp.tags, campaign_id)
        signal = self._signals[exp_id] = AbortSignal()
        self.store.audit("experiment_started", exp_id, plan.id)
        try:
            execution = Execution(
                plan, approval, store=self.store, spark=self.spark, endpoints=self._endpoints, signal=signal,
                listeners=self._listeners, campaign_id=campaign_id, exp_id=exp_id, keep_artifacts=self.config.keep_artifacts,
            )  # fmt: skip
        except BaseException as exc:
            self._signals.pop(exp_id, None)
            self.store.transition(exp_id, Phase.FAILED, f"could not start: {type(exc).__name__}")
            raise
        try:
            result = execution.execute()
        finally:
            self._signals.pop(exp_id, None)
        self.store.audit("experiment_finished", exp_id, f"{result.phase} {result.verdict}")
        return result

    def run(self, experiment: Experiment | str | Path, approved: bool = False) -> ExperimentResult:
        """Plan and execute in one step."""
        return self.execute(self.plan(experiment), approved=approved)

    # stopping and cleaning up -------------------------------------------------------------------------------
    def abort(self, experiment_id: str | None = None, reason: str = "stopped by the user") -> bool:
        """Stop a running experiment, also from another thread or process. True when a request was delivered."""
        if experiment_id is None:
            for signal in list(self._signals.values()):
                signal.set(reason)
            return bool(self._signals)
        return self.store.request_abort(experiment_id, reason)

    def cleanup(self, experiment_id: str | None = None) -> CleanupReport:
        """Finish the cleanup of interrupted experiments. Safe to call repeatedly."""
        self.store.recover_stale()
        if experiment_id is not None:
            ids = [self.store.resolve(experiment_id)]
        else:
            ids = [r["id"] for r in self.store.history(limit=1000) if r["phase"] == Phase.CLEANUP_REQUIRED.value]
        done = []
        for eid in ids:
            actions = [a for a in self.store.actions(eid) if not a.verified]
            for action in actions:
                try:
                    action.verified, action.error = self._undo(eid, action), None
                    action.done = True
                except Exception as exc:  # noqa: BLE001 - reported per action
                    action.error = f"{type(exc).__name__}: {exc}"
                self.store.save_action(eid, action)
            done += actions
            status = self.store.status(eid)
            if status["phase"] == Phase.CLEANUP_REQUIRED.value and not status["open_cleanup"]:
                self.store.transition(eid, Phase.FAILED, "cleanup was completed afterwards")
                self.store.audit("cleanup_completed", eid)
        return CleanupReport(complete=all(a.verified for a in done), actions=done)

    def _undo(self, exp_id: str, action: Any) -> bool:
        kind = action.kind
        if kind == "remove_dir":
            path = Path(action.target).resolve()
            if path.parent != self.store.runs:
                raise ChaosError(f"{path} is not a run directory of this store")
            return remove_tree(path)
        if kind == "stop_process":
            return _stop_leftovers(**{k: action.detail.get(k) for k in ("pids", "script", "started")})
        if kind == "restore_conf":
            before = action.detail.get("before", {})
            if self.spark is None:
                raise ChaosError("needs the SparkSession; if that session has ended, the settings ended with it: "
                                 "resolve with resolve_cleanup(experiment_id, note)")  # fmt: skip
            from .faults.environment import restore_conf

            return restore_conf(self.spark, before)
        if kind == "withdraw_fault" and action.target.startswith("endpoint:"):
            name = action.target.partition(":")[2]
            if name not in self._endpoints:
                raise ChaosError(f"register endpoint {name!r} first, or resolve it manually")
            self._endpoints[name].clear()
            return bool(self._endpoints[name].is_clear())
        if kind == "release_checkpoint":
            return True  # executor blocks do not outlive their SparkSession
        raise ChaosError("needs a manual check; confirm it with resolve_cleanup(experiment_id, note)")

    def resolve_cleanup(self, experiment_id: str, note: str) -> None:
        """Record that a person checked and completed the open actions. The note goes to the audit trail."""
        if len(note.strip()) < 10:
            raise ConfigurationError("describe how the cleanup was verified (at least 10 characters)")
        eid = self.store.resolve(experiment_id)
        for action in self.store.actions(eid):
            if not action.verified:
                action.verified, action.detail["resolved_by"] = True, f"{_user()}: {note}"
                self.store.save_action(eid, action)
        self.store.audit("cleanup_resolved_manually", eid, f"{_user()}: {note}")
        if self.store.status(eid)["phase"] == Phase.CLEANUP_REQUIRED.value:
            self.store.transition(eid, Phase.FAILED, f"cleanup confirmed manually: {note}")

    # campaigns -------------------------------------------------------------------------------------------------
    def campaign(
        self, name: str, experiments: Sequence[Experiment], *, stop_on_critical_failure: bool = False, repeat: int = 1
    ) -> Campaign:
        return Campaign(self, name, list(experiments), stop_on_critical_failure=stop_on_critical_failure, repeat=repeat)

    def load_campaign(self, path: str | Path) -> Campaign:
        doc, experiments = load_campaign_file(path)
        return Campaign(self, doc.name, experiments, stop_on_critical_failure=doc.stop_on_critical_failure, repeat=doc.repeat)

    # analysis --------------------------------------------------------------------------------------------------
    def result(self, ref: str) -> ExperimentResult:
        return ExperimentResult.model_validate(self.store.result(ref))

    def compare(
        self, baseline: str, candidate: str, thresholds: dict[str, tuple[float, float]] | None = None
    ) -> ComparisonReport:
        return compare_experiments(self.result(baseline), self.result(candidate), thresholds)

    def evaluate_recovery(self, result: ExperimentResult | str, objectives: RecoveryObjectives) -> RecoveryReport:
        return evaluate_recovery(self.result(result) if isinstance(result, str) else result, objectives)

    def _campaign_results(self, campaign_id: str | None) -> list[ExperimentResult]:
        if campaign_id is None:
            rows = self.store.history(limit=1000)
        else:
            rows = self.store.history(campaign=self.store.campaign(campaign_id)["id"], limit=1000)
        out = []
        for row in rows:
            if row["verdict"] is not None:
                out.append(self.result(row["id"]))
        return out

    def resilience_score(self, campaign_id: str | None = None) -> ResilienceScore:
        """Score one campaign, or everything in the store."""
        return score(self._campaign_results(campaign_id))

    def risks(self, campaign_id: str | None = None) -> list[Risk]:
        return assess_risks(self._campaign_results(campaign_id))

    # developer helpers --------------------------------------------------------------------------------------------
    def find_tolerance(
        self, experiment: Experiment, parameter: str, low: float, high: float, *, approved: bool = False, steps: int = 6
    ) -> ToleranceReport:
        """Bisect a numeric parameter of the first fault to find where the experiment stops passing.

        Assumes that a larger value is harder. The answer is a bracket, not a guarantee between its ends.
        """
        if not low < high or not 1 <= steps <= 20:
            raise ConfigurationError("find_tolerance needs low < high and 1 to 20 steps")
        fault = experiment.faults[0]
        if parameter not in type(fault).model_fields:
            raise ConfigurationError(f"{fault.type} has no parameter {parameter!r}")
        whole = isinstance(getattr(fault, parameter), int) and not isinstance(getattr(fault, parameter), bool)
        tried: list[tuple[float, str]] = []

        def passes(value: float) -> bool | None:
            data = {**fault.model_dump(exclude_unset=True), parameter: int(value) if whole else value}
            exp = experiment.replace(
                fault=[type(fault)(**data), *experiment.faults[1:]], name=f"{experiment.name}@{parameter}={value:g}"
            )
            result = self.run(exp, approved=approved)
            tried.append((value, result.verdict.value))
            return True if result.passed else False if result.verdict.value == "failed" else None

        def report(good: float | None, bad: float | None, note: str) -> ToleranceReport:
            return ToleranceReport(parameter=parameter, survives=good, fails=bad, tried=tried, note=note)

        first = passes(low)
        if first is not True:
            return report(None, low if first is False else None, "the experiment does not pass at the lowest value")
        last = passes(high)
        if last is not False:
            return report(
                high if last else low, None, "no failure up to the highest value" if last else "inconclusive at the highest value"
            )
        for _ in range(steps):
            if (whole and high - low <= 1) or high - low < 1e-9:
                break
            mid = (low + high) // 2 if whole else (low + high) / 2
            ok = passes(mid)
            if ok is None:
                return report(low, high, f"inconclusive at {mid:g}")
            low, high = (mid, high) if ok else (low, mid)
        return report(low, high, "")

    def check_idempotent(
        self, workload: Callable[..., Any], read_output: Callable[[], Any], **compare_args: Any
    ) -> ConsistencyReport:
        """Run a job twice and compare what ``read_output`` returns after each run.

        For jobs that write somewhere: the second run must not change the result of the first.
        """
        from .consistency import ComparePolicy
        from .sparkio import Snapshot, is_dataframe

        workload()
        first = read_output()
        if is_dataframe(first):
            first = Snapshot(first, "local_checkpoint", "").df
        workload()
        policy = ComparePolicy(method="keyed" if compare_args.get("keys") else "exact", **compare_args)
        return compare(first, read_output(), policy)

    def load_experiment(self, path: str | Path) -> LoadedExperiment:
        return load_experiment(path)


def _user() -> str:
    try:
        return getpass.getuser()
    except (OSError, KeyError, ImportError):
        return "unknown"


def _stop_leftovers(pids: list[int] | None, script: str | None, started: float | None) -> bool:
    """Verify that our child processes ended, and stop them if not.

    The operating system reuses process identifiers. A process counts as ours only if the recorded script is one of
    its arguments and it is not younger than the journal entry. Other processes are never touched.
    """
    if not pids:
        return True
    try:
        import psutil
    except ImportError as exc:
        raise ChaosError(f"install psutil to verify processes {pids}, or check them by hand") from exc
    from .driver import end_processes, process_tree

    gone = True
    for pid in pids:
        try:
            proc = psutil.Process(pid)
            ours = bool(script) and script in proc.cmdline() and proc.create_time() <= (started or 0) + 30
        except psutil.NoSuchProcess:
            continue
        if ours:
            gone = end_processes(process_tree(pid)) and gone
    return gone


__all__ = ["SparkChaos", "ToleranceReport"]
