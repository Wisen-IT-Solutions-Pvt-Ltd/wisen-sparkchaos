"""One Spark task attempt fails. Spark retries it and the output stays the same."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import Experiment, SteadyState, TaskFailure


def totals(ctx):
    orders = ctx.spark.range(1000).selectExpr("id % 5 AS store", "id AS amount")
    return ctx.tasks(orders, "orders").groupBy("store").sum("amount")


spark = make_spark()
chaos = make_chaos(spark)
expect = SteadyState(job_completes=True, output_equivalent=True, max_task_retries=2)
result = chaos.run(Experiment("one-task-fails", totals, TaskFailure(dataset="orders"), expect), approved=True)
result.summary()
result.assert_hypotheses_passed()
persistent = TaskFailure(dataset="orders", failure_mode="persistent")
result = chaos.run(Experiment("poisoned-partition", totals, persistent, SteadyState(fails_with="task failure")), approved=True)
result.assert_hypotheses_passed()
print("failed attempts before Spark gave up:", result.metric("failed_tasks"))
spark.stop()
