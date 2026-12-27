"""Move half of the rows to one key and look at the partition sizes. Row counts must not change."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import Experiment, SkewFault, SteadyState, skew_ratio

spark = make_spark()
clicks = spark.range(20_000).selectExpr("id", "id % 100 AS user_id")
fault = SkewFault(source="clicks", column="user_id", distribution="hot_key", intensity=0.5)
print("before:", skew_ratio(clicks, "user_id"))
print("after: ", skew_ratio(fault.apply(clicks), "user_id"))


def job(ctx):
    return ctx.source("clicks", clicks).groupBy("user_id").count()


def all_rows_counted(out):
    return out.agg({"count": "sum"}).first()[0] == 20_000


experiment = Experiment("hot-user", job, fault, SteadyState(job_completes=True, checks={"no row is lost": all_rows_counted}))
result = make_chaos(spark).run(experiment, approved=True)
result.summary()
result.assert_hypotheses_passed()
spark.stop()
