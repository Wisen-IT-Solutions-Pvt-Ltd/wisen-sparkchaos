"""A streaming sink fails after it has written. An idempotent sink survives the replay; an appending sink duplicates."""

from _common import make_chaos, make_spark
from wisen_sparkchaos import StreamingChaos, append_sink

batches = [[{"id": b * 10 + i, "value": i} for i in range(5)] for b in range(3)]
spark = make_spark()
streaming = StreamingChaos(make_chaos(spark))


def query(events):
    return events.where("value < 4")


good = streaming.test(query, "sink_failure_after_write", batches, "id long, value long", approved=True)
bad = streaming.test(query, "sink_failure_after_write", batches, "id long, value long", approved=True, sink=append_sink)
print("overwrite by batch id:", good.verdict.value)
print("append:", bad.verdict.value, "-", bad.metric("duplicate_rows"), "duplicate rows")
assert good.passed and bad.verdict == "failed"
spark.stop()
