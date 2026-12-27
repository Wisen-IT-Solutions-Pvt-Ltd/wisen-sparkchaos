"""A new column appears upstream. Selecting columns by name absorbs it; SELECT * passes it on."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import Experiment, SchemaDrift, SteadyState

spark = make_spark()
customers = spark.range(50).selectExpr("id", "concat('c', id) AS name")
drift = SchemaDrift(source="customers", changes=[{"operation": "add_column", "column": "segment", "target_type": "string"}])
print(drift.classify(customers.schema))
expect = SteadyState(job_completes=True, schema_preserved=True, output_equivalent=True)
chaos = make_chaos(spark)
star = chaos.run(Experiment("star", lambda ctx: ctx.source("customers", customers), drift, expect), approved=True)
named = chaos.run(
    Experiment("named", lambda ctx: ctx.source("customers", customers).select("id", "name"), drift, expect), approved=True
)
print("select *:", star.verdict.value, "| select id, name:", named.verdict.value)
assert star.verdict == "failed" and named.passed
spark.stop()
