"""Start from a template of the catalog instead of writing the fault and the hypothesis yourself."""

from _common import make_chaos, make_spark
from wisen_sparkchaos.scenarios import catalog, scenario

print(len(catalog()), "scenarios")
template = scenario("task-near-retry-limit")
print(template.purpose)
spark = make_spark()
result = make_chaos(spark).run(template.experiment(lambda ctx: ctx.spark.range(100)), approved=True)
print(result.verdict.value, "after", result.metric("failed_tasks"), "failed attempts")
result.assert_hypotheses_passed()
spark.stop()
