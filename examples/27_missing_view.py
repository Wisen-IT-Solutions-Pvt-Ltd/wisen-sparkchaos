"""An upstream view is missing or empty. An empty view is the dangerous case, because nothing fails."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import Experiment, SteadyState, ViewFault

spark = make_spark()
prices = spark.range(10).selectExpr("id", "id * 1.5 AS price")


def job(ctx):
    ctx.view("prices", prices)
    return ctx.spark.sql("SELECT count(*) AS n FROM prices")


chaos = make_chaos(spark)
missing = chaos.run(
    Experiment("missing", job, ViewFault(view="prices"), SteadyState(fails_with="TABLE_OR_VIEW_NOT_FOUND")), approved=True
)
empty = chaos.run(
    Experiment("empty", job, ViewFault(view="prices", mode="empty"), SteadyState(output_equivalent=True)), approved=True
)
print("missing view:", missing.verdict.value, "| empty view:", empty.verdict.value, [f.rule_id for f in empty.findings])
assert missing.passed and empty.verdict == "failed"
spark.stop()
