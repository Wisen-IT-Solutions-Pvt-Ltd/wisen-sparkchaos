"""Run a write twice: overwriting is safe to repeat, appending is not."""

import tempfile
from pathlib import Path

from _common import make_chaos, make_spark

spark = make_spark()
chaos = make_chaos(spark)
base = Path(tempfile.mkdtemp())
for mode in ("overwrite", "append"):
    path = (base / mode).as_posix()
    report = chaos.check_idempotent(
        lambda mode=mode, path=path: spark.range(10).write.mode(mode).parquet(path),
        lambda path=path: spark.read.schema("id long").parquet(path),
    )
    print(mode, "->", report.describe())
    assert report.equivalent is (mode == "overwrite")
spark.stop()
