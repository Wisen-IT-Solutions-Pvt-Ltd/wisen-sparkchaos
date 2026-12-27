from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def spark_available() -> str | None:
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return "PySpark is not installed"
    import shutil

    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        return "no Java runtime"
    return None


def make_session(master: str, **conf: str):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master(master).appName("sparkchaos-tests")
    settings = {
        "spark.sql.shuffle.partitions": "2",
        "spark.default.parallelism": "2",
        "spark.ui.port": "0",
        "spark.sql.session.timeZone": "UTC",
        **json.loads(os.environ.get("SPARKCHAOS_TEST_SPARK_CONF", "{}")),
        **conf,
    }
    for k, v in settings.items():
        builder = builder.config(k, v)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("OFF")
    return session


def plugin_args() -> list[str]:
    """Load the pytest plugin by name only if the package is not installed; twice is an error."""
    from importlib.metadata import entry_points

    installed = any(e.value == "wisen_sparkchaos.pytest_plugin" for e in entry_points(group="pytest11"))
    return [] if installed else ["-p", "wisen_sparkchaos.pytest_plugin"]


def require_spark() -> None:
    reason = spark_available()
    if reason:
        if os.environ.get("SPARKCHAOS_REQUIRE_SPARK"):
            pytest.fail(reason)
        pytest.skip(reason)


@pytest.fixture(scope="session")
def spark():
    require_spark()
    session = make_session("local[2,4]")
    yield session
    session.stop()


@pytest.fixture
def chaos(tmp_path):
    from wisen_sparkchaos import SparkChaos

    return SparkChaos(store=tmp_path / "store")


@pytest.fixture
def spark_chaos_session(spark, tmp_path: Path):
    from wisen_sparkchaos import SparkChaos

    return SparkChaos(spark, store=tmp_path / "store")
