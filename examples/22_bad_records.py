"""Null out some amounts. A job without validation reports a wrong total; a job with validation stops."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import DataCorruption, Experiment, SteadyState

spark = make_spark()
orders = spark.range(500).selectExpr("id", "CAST(id AS double) AS amount")
fault = DataCorruption(source="orders", columns=["amount"], corruption_types=["null_injection"], fraction=0.05)


def careless(ctx):
    return ctx.source("orders", orders).agg({"amount": "sum"})


def careful(ctx):
    data = ctx.source("orders", orders)
    bad = data.where("amount IS NULL").count()
    if bad:
        raise ValueError(f"validation failed: {bad} orders without an amount")
    return data.agg({"amount": "sum"})


chaos = make_chaos(spark)
silent = chaos.run(Experiment("careless", careless, fault, SteadyState(output_equivalent=True)), approved=True)
print("careless:", silent.verdict.value, [f.rule_id for f in silent.findings])
stopped = chaos.run(Experiment("careful", careful, fault, SteadyState(fails_with="validation failed")), approved=True)
print("careful:", stopped.verdict.value)
assert silent.verdict == "failed" and stopped.passed
spark.stop()
