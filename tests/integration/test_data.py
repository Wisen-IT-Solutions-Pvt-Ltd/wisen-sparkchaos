"""Data faults and the consistency validator."""

from __future__ import annotations

import math

import pytest

from wisen_sparkchaos import (
    ChaosError,
    ComparePolicy,
    ConsistencyValidator,
    DataCorruption,
    DuplicateDetector,
    Experiment,
    SchemaDrift,
    SkewFault,
    SparkConfFault,
    SteadyState,
    ViewFault,
    skew_ratio,
)

pytestmark = pytest.mark.spark
V = ConsistencyValidator()


@pytest.fixture(scope="module")
def orders(spark):
    return spark.range(0, 2000, 1, 4).selectExpr(
        "id", "cast(id % 50 as int) customer_id", "cast(id * 1.5 as double) amount",
        "cast(id as decimal(12,2)) price", "concat('name-', id) name", "timestamp_seconds(id) ts",
    )  # fmt: skip


def test_corruption_fraction_schema_and_repeatability(orders):
    f = DataCorruption(columns=("amount",), corruption_types=("null_injection",), fraction=0.1, seed=7)
    out = f.apply(orders)
    nulls = out.where("amount is null").count()
    assert 120 < nulls < 280
    assert nulls == f.affected_rows(orders)
    assert out.schema.simpleString() == orders.schema.simpleString()
    assert V.compare(out, f.apply(orders)).equivalent
    assert V.compare(out, f.apply(orders.repartition(3))).equivalent  # selection depends on content only
    assert orders.where("amount is null").count() == 0


@pytest.mark.parametrize(
    ("kind", "column", "predicate"),
    [
        ("invalid_numeric", "amount", "isnan(amount)"),
        ("invalid_numeric", "customer_id", "customer_id = -1"),
        ("numeric_overflow", "customer_id", "customer_id = 2147483647"),
        ("numeric_overflow", "price", "price = 9999999999.99"),
        ("numeric_overflow", "amount", "amount > 1e300"),
        ("negative_value", "amount", "amount < 0"),
        ("negative_value", "price", "price = -1"),
        ("invalid_timestamp", "ts", "year(ts) = 1"),
        ("invalid_timestamp", "name", "name = '9999-99-99T99:99:99'"),
        ("malformed_json", "name", "name like '{\"broken\"%'"),
        ("bad_encoding", "name", "name like '\ufffd%'"),
        ("truncated_value", "name", "length(name) < 6"),
        ("unexpected_category", "name", "name = '__UNEXPECTED__'"),
    ],
)
def test_each_corruption_type(orders, kind, column, predicate):
    f = DataCorruption(columns=(column,), corruption_types=(kind,), fraction=0.1)
    assert f.apply(orders).where(predicate).count() == f.affected_rows(orders) > 0


def test_mixed_types_and_row_level(orders):
    f = DataCorruption(columns=("name", "amount"), corruption_types=("null_injection", "unexpected_category"), fraction=0.5)
    out = f.apply(orders)
    assert out.where("name is null").count() > 100 and out.where("name = '__UNEXPECTED__'").count() > 100
    dup = DataCorruption(corruption_types=("duplicate_records",), fraction=0.1)
    assert dup.apply(orders).count() == 2000 + dup.affected_rows(orders)
    gone = DataCorruption(corruption_types=("missing_records",), fraction=0.1)
    assert gone.apply(orders).count() == 2000 - gone.affected_rows(orders)


def test_corruption_errors(orders):
    with pytest.raises(ChaosError, match="not in the DataFrame"):
        DataCorruption(columns=("nope",), corruption_types=("null_injection",)).apply(orders)
    with pytest.raises(ChaosError, match="none of"):
        DataCorruption(columns=("name",), corruption_types=("numeric_overflow",)).apply(orders)


def test_empty_and_odd_column_names(spark):
    df = spark.createDataFrame([(1, "x")], "`a.b` int, `we``ird` string")
    f = DataCorruption(columns=("a.b",), corruption_types=("null_injection",), fraction=1.0)
    assert f.apply(df).collect()[0][0] is None
    empty = df.limit(0)
    assert f.apply(empty).count() == 0 and f.affected_rows(empty) == 0


@pytest.mark.parametrize("dist", ["hot_key", "zipf", "null_keys"])
def test_skew(orders, dist):
    f = SkewFault(column="customer_id", distribution=dist, intensity=0.8)
    out = f.apply(orders)
    assert out.count() == 2000 and out.columns == orders.columns
    assert out.schema["customer_id"].dataType == orders.schema["customer_id"].dataType
    before, after = skew_ratio(orders, "customer_id"), skew_ratio(out, "customer_id")
    assert before["ratio"] == 1.0 and after["ratio"] > 5
    assert 0.74 < f.affected_rows(orders) / 2000 < 0.86
    if dist == "hot_key":
        assert 0.75 < after["top_key_share"] < 0.88
    if dist == "zipf":
        # Rank 1 of a bounded Pareto(1.5) over 50 keys holds (1 - 2^-0.5) / (1 - 51^-0.5) = 34% of the redrawn rows.
        assert after["top_key_share"] == pytest.approx(0.8 * 0.3406 + 0.2 / 50, abs=0.04)
    assert out.select("id").distinct().count() == 2000


def test_schema_drift(orders):
    drift = SchemaDrift(
        changes=[
            {"operation": "add_column", "column": "extra", "target_type": "int"},
            {"operation": "drop_column", "column": "ts"},
            {"operation": "rename_column", "column": "name", "new_name": "full_name"},
            {"operation": "change_type", "column": "amount", "target_type": "string"},
            {"operation": "reorder_columns"},
        ]
    )
    out = drift.apply(orders)
    assert out.columns == ["extra", "full_name", "price", "amount", "customer_id", "id"]
    assert dict(out.dtypes)["amount"] == "string"
    labels = [c["classification"] for c in drift.classify(orders.schema)]
    assert labels == ["compatible", "breaking", "breaking", "breaking", "potentially_incompatible"]


def test_nested_drop(spark):
    df = spark.sql("select named_struct('city','x','zip',1) address")
    out = SchemaDrift(changes=[{"operation": "drop_column", "column": "address.zip"}]).apply(df)
    assert out.schema.simpleString() == "struct<address:struct<city:string>>"


# consistency ----------------------------------------------------------------------------------------


def test_exact_multiset(spark):
    a = spark.createDataFrame([(1, "x"), (1, "x"), (2, None)], "k int, v string")
    assert V.compare(a, a.repartition(3)).equivalent
    b = spark.createDataFrame([(1, "x"), (1, "x"), (1, "x"), (3, "y")], "k int, v string")
    r = V.compare(a, b)
    assert (r.equivalent, r.missing_rows, r.unexpected_rows, r.duplicate_rows) == (False, 1, 2, 1)
    assert len(r.samples["missing"]) == 1
    with pytest.raises(AssertionError, match="1 missing"):
        r.assert_equivalent()


def test_special_values_and_maps(spark):
    schema = "d double, m map<string,int>, s struct<m:map<string,int>>, a array<struct<x:int>>"
    a = spark.createDataFrame([(float("nan"), {"a": 1, "b": 2}, ({"z": 1},), [(1,)]), (0.0, None, None, None)], schema)
    b = spark.createDataFrame([(-0.0, None, None, None), (float("nan"), {"b": 2, "a": 1}, ({"z": 1},), [(1,)])], schema)
    assert V.compare(a, b).equivalent
    assert V.compare(a, b, method="fingerprint").equivalent
    assert V.compare(a, b, method="fingerprint").exact is False


def test_keyed_tolerance(spark):
    a = spark.createDataFrame([(1, 1.0), (2, 2.0), (None, 3.0), (4, None)], "k int, v double")
    b = spark.createDataFrame([(1, 1.0 + 1e-9), (2, 2.0), (None, 3.0), (4, None)], "k int, v double")
    assert not V.compare(a, b).equivalent
    assert V.compare(a, b, keys=["k"], numeric_tolerance=1e-6).equivalent
    c = spark.createDataFrame([(1, 1.5), (2, None), (None, 3.0), (4, None)], "k int, v double")
    r = V.compare(a, c, keys=["k"], numeric_tolerance=1e-6)
    assert (r.equivalent, r.changed_rows, r.changed_columns) == (False, 2, {"v": 2})
    twice = a.union(a)
    assert V.compare(twice, twice, keys=["k"]).equivalent is None  # keys are not unique: not comparable, not passed


def test_schema_difference(spark):
    a, b = spark.sql("select 1 k, 'x' v"), spark.sql("select 1L k, 'x' w")
    r = V.compare(a, b)
    assert r.equivalent is False and r.schema_equal is False and len(r.schema_differences) == 3
    assert V.compare(a, b.withColumnRenamed("w", "v"), ignore_columns=["k"]).equivalent


def test_duplicates_ignore_legitimate_ones(spark):
    a = spark.createDataFrame([(1,), (1,), (2,)], "k int")
    b = spark.createDataFrame([(1,), (1,), (1,), (3,)], "k int")
    r = DuplicateDetector().compare(a, b, ["k"])
    assert (r.baseline_duplicates, r.fault_induced, r.missing, r.unexpected, r.clean) == (1, 1, 1, 2, False)
    assert DuplicateDetector().compare(a, a, ["k"]).clean


# data faults in experiments -----------------------------------------------------------------------------


def revenue(ctx):
    df = ctx.source("orders", ctx.spark.range(0, 200, 1, 2).selectExpr("id", "id % 5 c", "cast(id as double) amount"))
    return df.groupBy("c").sum("amount")


def test_corruption_experiment_silent_acceptance(spark_chaos_session):
    f = DataCorruption(source="orders", columns=("amount",), corruption_types=("null_injection",), fraction=0.2)
    r = spark_chaos_session.run(
        Experiment("c", revenue, f, SteadyState(job_completes=True, output_equivalent=True)), approved=True
    )
    assert r.verdict == "failed" and "DAT003" in {x.rule_id for x in r.findings}
    assert next(e for e in r.events if e["kind"] == "activated")["rows"] > 10


def test_unmatched_source_and_zero_rows_are_inconclusive(spark_chaos_session):
    f = DataCorruption(source="other", columns=("amount",), corruption_types=("null_injection",))
    r = spark_chaos_session.run(Experiment("c", revenue, f, SteadyState(job_completes=True)), approved=True)
    assert r.verdict == "inconclusive"
    f = DataCorruption(source="orders", columns=("amount",), corruption_types=("null_injection",), fraction=1e-6)
    r = spark_chaos_session.run(Experiment("c", revenue, f, SteadyState(job_completes=True)), approved=True)
    assert r.verdict == "inconclusive" and any("no row" in x for x in r.limitations)


def test_guard_fails_loudly(spark_chaos_session):
    def guarded(ctx):
        df = ctx.source("orders", ctx.spark.range(100).selectExpr("id", "cast(id as double) amount"))
        if df.where("amount is null").limit(1).count():
            raise ValueError("null amounts rejected")
        return df

    f = DataCorruption(source="orders", columns=("amount",), corruption_types=("null_injection",), fraction=0.5)
    r = spark_chaos_session.run(Experiment("g", guarded, f, SteadyState(fails_with="null amounts")), approved=True)
    r.assert_hypotheses_passed()
    assert [x.role for x in r.runs].count("recovery") == 0


def test_checks_and_skew(spark_chaos_session):
    f = SkewFault(source="orders", column="c", intensity=0.7)
    hyp = SteadyState(
        job_completes=True, checks={"total kept": lambda df: df.selectExpr("sum(`sum(amount)`)").first()[0] == 19900.0}
    )
    r = spark_chaos_session.run(Experiment("s", revenue, f, hyp), approved=True)
    r.assert_hypotheses_passed()


def test_schema_drift_breaks_job(spark_chaos_session):
    f = SchemaDrift(source="orders", changes=[{"operation": "drop_column", "column": "amount"}])
    r = spark_chaos_session.run(
        Experiment("d", revenue, f, SteadyState(fails_with="UNRESOLVED_COLUMN|cannot resolve")), approved=True
    )
    r.assert_hypotheses_passed()


def test_conf_fault_is_restored(spark, spark_chaos_session):
    before = spark.conf.get("spark.sql.shuffle.partitions")
    seen = []

    def job(ctx):
        seen.append(ctx.spark.conf.get("spark.sql.shuffle.partitions"))
        return revenue(ctx)

    f = SparkConfFault(settings={"spark.sql.shuffle.partitions": 1, "spark.sql.join.preferSortMergeJoin": True})
    r = spark_chaos_session.run(Experiment("p", job, f), approved=True)
    r.assert_hypotheses_passed()
    assert seen == [before, before, "1"] and spark.conf.get("spark.sql.shuffle.partitions") == before


@pytest.mark.parametrize("mode", ["missing", "empty"])
def test_view_fault(spark, spark_chaos_session, mode):
    def job(ctx):
        ctx.view("chaos_orders", ctx.spark.range(10))
        return ctx.spark.sql("select count(*) n from chaos_orders")

    hyp = SteadyState(fails_with="TABLE_OR_VIEW_NOT_FOUND") if mode == "missing" else SteadyState(output_equivalent=True)
    r = spark_chaos_session.run(Experiment("v", job, ViewFault(view="chaos_orders", mode=mode), hyp), approved=True)
    assert r.verdict == ("passed" if mode == "missing" else "failed")
    assert not spark.catalog.tableExists("chaos_orders")


def test_view_never_replaces_existing(spark, spark_chaos_session):
    spark.range(3).createOrReplaceTempView("mine")

    def job(ctx):
        ctx.view("mine", ctx.spark.range(10))

    r = spark_chaos_session.run(Experiment("v", job, ViewFault(view="mine"), SteadyState(job_completes=True)), approved=True)
    assert r.phase == "failed" and "already exists" in r.reason
    assert spark.table("mine").count() == 3
    spark.catalog.dropTempView("mine")


def test_nondeterministic_workload_is_inconclusive(spark_chaos_session):
    def job(ctx):
        return ctx.source("x", ctx.spark.range(50)).selectExpr("id", "uuid() u")

    f = DataCorruption(source="x", corruption_types=("duplicate_records",), fraction=0.5)
    r = spark_chaos_session.run(Experiment("n", job, f, SteadyState(output_equivalent=True)), approved=True)
    assert r.verdict == "inconclusive" and "DAT004" in {x.rule_id for x in r.findings}


def test_multiple_outputs(spark_chaos_session):
    def job(ctx):
        df = ctx.source("x", ctx.spark.range(50))
        return {"all": df, "sum": df.selectExpr("sum(id) s")}

    f = DataCorruption(source="x", corruption_types=("missing_records",), fraction=0.5)
    r = spark_chaos_session.run(Experiment("m", job, f, SteadyState(output_equivalent=True)), approved=True)
    assert r.verdict == "failed" and "all:" in r.consistency.note and "sum:" in r.consistency.note


def test_compare_values_nan():
    from wisen_sparkchaos.consistency import compare

    assert compare([1.0, math.nan], [1.0, math.nan], ComparePolicy()).equivalent
    assert compare({"a": 1}, {"a": True}, ComparePolicy()).equivalent is False
