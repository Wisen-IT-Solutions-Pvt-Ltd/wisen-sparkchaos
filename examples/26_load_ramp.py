"""Raise the input size step by step until a step fails, takes too long, or the list ends."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import load_ramp


def job(ctx):
    return ctx.spark.range(int(ctx.scale)).selectExpr("id % 100 AS k").groupBy("k").count()


spark = make_spark()
report = load_ramp(make_chaos(spark), job, [1_000, 100_000, 1_000_000], max_step_seconds=60, approved=True)
report.summary()
assert report.largest_passing == 1_000_000
spark.stop()
