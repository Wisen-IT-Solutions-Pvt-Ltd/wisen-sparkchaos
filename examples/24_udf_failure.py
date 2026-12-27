"""A Python UDF raises once. The task is retried and the result is unchanged."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import Experiment, SteadyState, UdfFault


def job(ctx):
    from pyspark.sql.functions import udf

    double = udf(ctx.udf("double", lambda x: x * 2), "long")
    return ctx.spark.range(100).select(double("id").alias("value"))


spark = make_spark()
fault = UdfFault(udf="double", kind="exception")
result = make_chaos(spark).run(
    Experiment("udf", job, fault, SteadyState(job_completes=True, output_equivalent=True)), approved=True
)
result.summary()
result.assert_hypotheses_passed()
spark.stop()
