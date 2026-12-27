"""Kills a real executor of a local-cluster session. Run with: python -m pytest -m infrastructure"""

from __future__ import annotations

import pytest

from wisen_sparkchaos import ExecutorLoss, Experiment, SafetyPolicy, Schedule, SparkChaos, SteadyState
from wisen_sparkchaos.exceptions import ApprovalError, SafetyViolation

pytestmark = [pytest.mark.spark, pytest.mark.infrastructure]


@pytest.fixture(scope="module")
def cluster():
    from conftest import make_session, require_spark

    require_spark()
    session = make_session("local-cluster[2,1,1024]", **{"spark.executor.memory": "1g"})
    session.range(0, 100, 1, 4).selectExpr("sum(id)").collect()
    yield session
    session.stop()


def job(ctx):
    base = ctx.spark.range(0, 20_000, 1, 4).selectExpr("id", "id % 10 k").repartition(4, "k").cache()
    base.count()
    ctx.trigger("executor_loss")  # cached blocks and shuffle files of the victim are gone from here on
    out = base.groupBy("k").sum("id").collect()
    base.unpersist()
    return sorted((r[0], r[1]) for r in out)


def test_real_executor_loss(cluster, tmp_path):
    policy = SafetyPolicy(allow_infrastructure_faults=True)
    chaos = SparkChaos(cluster, "chaos-cluster", policy, store=tmp_path)
    fault = ExecutorLoss(mode="infrastructure", schedule=Schedule(trigger="manual"))
    exp = Experiment(
        "kill", job, fault, SteadyState(job_completes=True, output_equivalent=True, max_recovery_seconds=300), baseline_runs=2
    )
    with pytest.raises(ApprovalError, match="confirm_environment"):
        chaos.run(exp, approved=True)
    plan = chaos.plan(exp)
    result = chaos.execute(plan, chaos.approve(plan, "tester", confirm_environment="chaos-cluster"))
    result.assert_hypotheses_passed()
    result.assert_cleanup_complete()
    killed = next(e for e in result.events if e["kind"] == "activated")
    back = next(e for e in result.events if e["kind"] == "recovered")
    assert len(killed["executors"]) == 1
    assert set(killed["executors"]).isdisjoint(back["executors"]) and len(back["executors"]) == 2
    assert result.fault_fidelity[0]["category"] == "infrastructure"
    assert result.blast_radius_observed["executors"] == 1


def test_never_kills_the_last_executor(cluster, tmp_path):
    chaos = SparkChaos(
        cluster, "chaos-cluster", SafetyPolicy(allow_infrastructure_faults=True, max_affected_executors=5), store=tmp_path
    )
    exp = Experiment("kill", job, ExecutorLoss(mode="infrastructure", target_count=2))
    with pytest.raises(SafetyViolation, match="survivor"):
        chaos.run(exp, approved=True)
