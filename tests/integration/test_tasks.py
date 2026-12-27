"""Task, worker and UDF faults on a real local Spark session."""

from __future__ import annotations

import pytest

from wisen_sparkchaos import (
    ExecutorLoss,
    Experiment,
    RestartPolicy,
    SteadyState,
    TaskFailure,
    UdfFault,
)

pytestmark = pytest.mark.spark
EXACT = SteadyState(job_completes=True, output_equivalent=True)


def totals(spark):
    return spark.range(0, 400, 1, 2).selectExpr("id % 7 as k", "id").groupBy("k").sum("id")


def run(chaos, exp):
    return chaos.run(exp, approved=True)


def test_transient_task_failure_is_retried_by_spark(spark_chaos_session):
    r = run(
        spark_chaos_session,
        Experiment("t", totals, TaskFailure(failure_mode="transient", max_failures=1),
                   SteadyState(job_completes=True, output_equivalent=True, max_task_retries=1, max_recovery_seconds=30)),
    )  # fmt: skip
    r.assert_hypotheses_passed()
    r.assert_cleanup_complete()
    assert r.metric("failed_tasks") == 1
    assert r.metric("activations") == 1
    assert r.metric("task_max_failures") == 4
    assert r.metric("leaked_cached_rdds") == 0
    kinds = [e["kind"] for e in r.events]
    assert kinds.index("activated") < kinds.index("recovered")
    assert r.metric("recovery_seconds") > 0
    assert r.blast_radius_observed["partitions"] == 1


def test_baseline_has_no_failed_tasks(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(), EXACT))
    assert all(x.spark["failed_tasks"] == 0 for x in r.runs if x.role == "baseline")
    assert all(x.spark["jobs"] >= 1 for x in r.runs)


def test_persistent_failure_exhausts_attempts(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(failure_mode="persistent"), EXACT))
    assert r.verdict == "failed"
    fault = next(x for x in r.runs if x.role == "fault")
    assert fault.error_injected is True
    assert r.metric("failed_tasks") == 4
    assert {"TSK002", "REC001"} <= {f.rule_id for f in r.findings}


def test_restart_recovers_after_withdrawal(spark_chaos_session):
    r = run(
        spark_chaos_session,
        Experiment("t", totals, TaskFailure(failure_mode="persistent"), SteadyState(recovers=True, output_equivalent=True)),
    )
    r.assert_hypotheses_passed()
    assert [x.role for x in r.runs][-1] == "recovery"
    assert "REC002" in {f.rule_id for f in r.findings}


def test_restart_with_lasting_fault_fails(spark_chaos_session):
    r = run(
        spark_chaos_session,
        Experiment("t", totals, TaskFailure(failure_mode="persistent"), SteadyState(recovers=True),
                   restart=RestartPolicy(max_restarts=1, withdraw_fault=False)),
    )  # fmt: skip
    assert r.verdict == "failed"
    assert "REC004" in {f.rule_id for f in r.findings}


def test_missing_partition_is_inconclusive_not_passed(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(target_partition=999), EXACT))
    assert r.verdict == "inconclusive"
    assert "EXP001" in {f.rule_id for f in r.findings}
    with pytest.raises(AssertionError, match="never acted"):
        r.assert_hypotheses_passed()


def test_python_worker_crash(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(kind="worker_crash"), EXACT))
    r.assert_hypotheses_passed()
    assert r.metric("failed_tasks") >= 1


def test_delay_and_serialization(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(kind="delay", delay_seconds=0.5), EXACT))
    r.assert_hypotheses_passed()
    assert r.metric("runtime_seconds") >= 0.5 and r.metric("failed_tasks") == 0
    assert r.resilience_categories == ["cpu"]
    r = run(spark_chaos_session, Experiment("t", totals, TaskFailure(kind="serialization"), EXACT))
    r.assert_hypotheses_passed()


def test_executor_loss_simulation_is_labelled_synthetic(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", lambda spark: spark.range(0, 100, 1, 2), ExecutorLoss(target_count=2), EXACT))
    r.assert_hypotheses_passed()
    assert r.fault_fidelity[0]["category"] == "synthetic"
    assert r.metric("failed_tasks") == 2


def test_baseline_pays_for_the_same_instrumentation(spark):
    """Otherwise the cost of the pass-through step would be reported as an effect of the fault."""
    fault = TaskFailure(dataset="d")
    df = spark.range(3)

    instrumented = fault.without_fault("d", df)
    assert instrumented is not df and instrumented.schema == df.schema and instrumented.count() == 3
    assert fault.without_fault("other", df) is df
    assert ExecutorLoss(mode="infrastructure", dataset="d").without_fault("d", df) is df


def test_named_dataset_and_action_amplification(spark_chaos_session):
    def job(ctx):
        base = ctx.tasks(ctx.spark.range(0, 40, 1, 2), "base")
        base.count()
        base.count()
        return base.selectExpr("sum(id) s")

    r = run(spark_chaos_session, Experiment("t", job, TaskFailure(dataset="base"), EXACT))
    r.assert_hypotheses_passed()
    assert r.metric("activations") == 3
    assert "TSK004" in {f.rule_id for f in r.findings}


def udf_job(ctx):
    from pyspark.sql import functions as F

    f = F.udf(ctx.udf("double", lambda x: x * 2), "long")
    return ctx.spark.range(0, 40, 1, 2).select("id", f("id").alias("y"))


def test_udf_exception_retried(spark_chaos_session):
    r = run(spark_chaos_session, Experiment("t", udf_job, UdfFault(udf="double"), EXACT))
    r.assert_hypotheses_passed()
    assert r.metric("failed_tasks") == 1


def test_udf_null_results_are_detected(spark_chaos_session):
    fault = UdfFault(udf="double", kind="null_result", failure_mode="persistent", every=5)
    r = run(spark_chaos_session, Experiment("t", udf_job, fault, EXACT))
    assert r.verdict == "failed"
    assert r.consistency.missing_rows == 4
    assert "DAT003" in {f.rule_id for f in r.findings}


def test_pandas_udf(spark_chaos_session):
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")

    def job(ctx):
        import pandas as pd
        from pyspark.sql.functions import pandas_udf

        def plus(s):
            return s + 1

        plus.__annotations__ = {"s": pd.Series, "return": pd.Series}

        return ctx.spark.range(0, 40, 1, 2).select(pandas_udf(ctx.udf("plus", plus), "long")("id").alias("y"))

    r = run(spark_chaos_session, Experiment("t", job, UdfFault(udf="plus"), EXACT))
    r.assert_hypotheses_passed()


def test_timeout_aborts_running_spark_job(spark_chaos_session):
    exp = Experiment("slow", totals, TaskFailure(kind="delay", delay_seconds=120), EXACT, timeout_seconds=12, baseline_runs=1)
    r = run(spark_chaos_session, exp)
    assert r.phase == "aborted" and r.verdict == "inconclusive"
    assert "timeout" in r.reason
    assert all(h.outcome == "not_evaluated" for h in r.hypotheses)
    r.assert_cleanup_complete()


def test_pass_through_keeps_schema_without_arrow(spark, monkeypatch):
    import sys

    from wisen_sparkchaos.faults.tasks import pass_through

    df = spark.createDataFrame([(1, {"a": 1.5}, [None, "x"]), (None, None, [])], "a int, m map<string,double>, l array<string>")

    def same(rows):
        yield from rows

    assert sorted(map(str, pass_through(df, same).collect())) == sorted(map(str, df.collect()))
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    out = pass_through(df, same)
    assert out.schema == df.schema and sorted(map(str, out.collect())) == sorted(map(str, df.collect()))
