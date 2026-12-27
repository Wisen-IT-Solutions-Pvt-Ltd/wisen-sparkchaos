"""Shared setup: a temporary history, so that examples leave nothing behind, and a small local session."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from wisen_sparkchaos import SafetyPolicy, SparkChaos

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def make_chaos(spark: Any = None, **policy: Any) -> SparkChaos:
    store = Path(tempfile.mkdtemp(prefix="sparkchaos-example-"))
    return SparkChaos(spark, "local-test", SafetyPolicy(**policy), store=store)


def make_spark() -> Any:
    """local[2,4]: two cores and four attempts per task, like the default of a real cluster."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master("local[2,4]").appName("sparkchaos-example")
    settings = {"spark.sql.shuffle.partitions": "2", "spark.ui.showConsoleProgress": "false", "spark.ui.port": "0"}
    for key, value in {**settings, **json.loads(os.environ.get("SPARKCHAOS_TEST_SPARK_CONF", "{}"))}.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("OFF")
    return session
