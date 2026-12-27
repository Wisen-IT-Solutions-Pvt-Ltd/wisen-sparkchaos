"""Streaming restarts, checkpoints, load ramps and tolerance search on real Spark."""

from __future__ import annotations

import pytest

from wisen_sparkchaos import (
    CheckpointFault,
    Experiment,
    RecoveryObjectives,
    SparkChaos,
    SteadyState,
    StreamingChaos,
    append_sink,
    load_ramp,
)

pytestmark = pytest.mark.spark
BATCHES = [[{"id": b * 10 + i, "v": i} for i in range(5)] for b in range(3)]
SCHEMA = "id long, v long"


def rules(r):
    return {f.rule_id for f in r.findings}


def test_query_restarts_from_checkpoint(spark_chaos_session):
    r = StreamingChaos(spark_chaos_session).test(lambda s: s.where("v < 4"), "query_restart", BATCHES, SCHEMA, approved=True)
    r.assert_hypotheses_passed()
    assert r.consistency.baseline_rows == 12
    fault, recovery = r.runs[-2:]
    assert fault.error_injected and recovery.role == "recovery"
    assert r.metric("custom.stream_batches") == 2  # batch 0 was committed before the failure
    assert r.metric("baseline_custom.stream_batches") == 3


def test_idempotent_and_append_sinks_differ(spark_chaos_session):
    sc = StreamingChaos(spark_chaos_session)
    good = sc.test(lambda s: s, "sink_failure_after_write", BATCHES, SCHEMA, approved=True)
    good.assert_hypotheses_passed()
    bad = sc.test(lambda s: s, "sink_failure_after_write", BATCHES, SCHEMA, approved=True, sink=append_sink)
    assert bad.verdict == "failed"
    assert bad.metric("duplicate_rows") == 5
    assert "DAT002" in rules(bad)


def test_checkpoint_loss_with_append_sink(spark_chaos_session):
    r = StreamingChaos(spark_chaos_session).test(lambda s: s, "checkpoint_loss", BATCHES, SCHEMA, approved=True, sink=append_sink)
    assert r.verdict == "failed" and r.metric("duplicate_rows") == 10


def test_source_interruption(spark_chaos_session):
    r = StreamingChaos(spark_chaos_session).test(lambda s: s, "source_interruption", BATCHES, SCHEMA, approved=True)
    r.assert_hypotheses_passed()
    assert r.metric("recovery_seconds") >= 1.0


def test_duplicate_and_malformed_events(spark_chaos_session):
    sc = StreamingChaos(spark_chaos_session)
    r = sc.test(lambda s: s, "duplicate_events", BATCHES, SCHEMA, approved=True)
    assert r.verdict == "failed" and r.metric("duplicate_rows") > 0
    hyp = SteadyState(job_completes=True, checks={"no nulls": lambda df: df.where("id is null").count() == 0})
    r = sc.test(lambda s: s, "malformed_events", BATCHES, SCHEMA, hyp, approved=True)
    assert r.verdict == "failed"
    r = sc.test(lambda s: s.where("id is not null"), "malformed_events", BATCHES, SCHEMA, hyp, approved=True)
    r.assert_hypotheses_passed()


@pytest.mark.parametrize(
    ("mode", "state"), [("intact", "reused"), ("missing", "built"), ("truncated", "rebuilt"), ("incomplete", "rebuilt")]
)
def test_parquet_checkpoint(spark_chaos_session, mode, state):
    def job(ctx):
        clean = ctx.checkpoint("clean", lambda: ctx.spark.range(100).selectExpr("id", "id % 3 k"))
        ctx.boundary("after-clean")
        ctx.record_recovery_point(1.0)
        return clean.groupBy("k").count()

    exp = Experiment(
        "c",
        job,
        CheckpointFault(artifact="clean", boundary="after-clean", mode=mode),
        SteadyState(recovers=True, output_equivalent=True),
    )
    r = spark_chaos_session.run(exp, approved=True)
    r.assert_hypotheses_passed()
    assert r.checkpoints == {"clean": state}
    report = spark_chaos_session.evaluate_recovery(r, RecoveryObjectives(rto_seconds=100, require_output_consistency=True))
    assert report.compliant


def test_load_ramp(spark_chaos_session):
    report = load_ramp(
        spark_chaos_session, lambda ctx: ctx.spark.range(int(ctx.scale)).selectExpr("sum(id)"), [100, 10_000], approved=True
    )
    assert report.largest_passing == 10_000 and report.stopped == "all steps completed"
    assert report.steps[0].spark["jobs"] >= 1

    def breaks(ctx):
        if ctx.scale > 500:
            raise MemoryError("too big")

    report = load_ramp(spark_chaos_session, breaks, [100, 1000, 10_000], approved=True)
    assert report.largest_passing == 100 and len(report.steps) == 2


def test_check_idempotent(spark, tmp_path):
    chaos = SparkChaos(spark, store=tmp_path / "s")
    good, bad = str(tmp_path / "good"), str(tmp_path / "bad")

    def read(path):
        return lambda: spark.read.schema("id long").parquet(path)

    assert chaos.check_idempotent(lambda: spark.range(5).write.mode("overwrite").parquet(good), read(good)).equivalent
    report = chaos.check_idempotent(lambda: spark.range(5).write.mode("append").parquet(bad), read(bad))
    assert report.equivalent is False and report.duplicate_rows == 5
