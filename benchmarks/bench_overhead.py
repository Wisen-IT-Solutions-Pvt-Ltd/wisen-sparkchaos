"""Measure what the framework adds around a workload. Writes JSON and prints a table.

    python benchmarks/bench_overhead.py [--spark] [--repeat 15] [--out benchmarks/results/overhead.json]

Only the framework's own cost is measured. The numbers say nothing about the resilience of any workload.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "examples")]

from _common import make_spark
from wisen_sparkchaos import Experiment, ServiceFault, SparkChaos, SteadyState, TaskFailure, __version__
from wisen_sparkchaos.reporting import render


def job(ctx: Any) -> int:
    try:
        return ctx.call("api", lambda: 1)
    except ConnectionError:
        return 1


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark", action="store_true")
    parser.add_argument("--repeat", type=int, default=15)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    rows: dict[str, dict[str, float]] = {}

    def measure(name: str, fn: Callable[[], Any], repeat: int = args.repeat) -> None:
        fn()  # warm up imports and caches
        times = []
        for _ in range(repeat):
            t0 = time.perf_counter()
            fn()
            times.append((time.perf_counter() - t0) * 1000)
        rows[name] = {
            "median_ms": round(statistics.median(times), 2),
            "min_ms": round(min(times), 2),
            "max_ms": round(max(times), 2),
            "runs": repeat,
        }

    chaos = SparkChaos(store=tempfile.mkdtemp())
    exp = Experiment("bench", job, ServiceFault(target="api"), SteadyState(job_completes=True, output_equivalent=True))
    measure("plan with safety checks (no Spark)", lambda: chaos.plan(exp))
    measure("complete experiment, 3 runs of an empty workload (no Spark)", lambda: chaos.run(exp, approved=True))
    result = chaos.run(exp, approved=True)
    for fmt in ("html", "json"):
        measure(f"render {fmt} report", lambda fmt=fmt: render([result], fmt))

    if args.spark:
        spark = make_spark()
        chaos = SparkChaos(spark, store=tempfile.mkdtemp())

        def spark_job(ctx: Any) -> Any:
            return ctx.tasks(ctx.spark.range(0, 100_000, 1, 2), "d").selectExpr("id % 10 AS k").groupBy("k").count()

        plain = lambda: spark.range(0, 100_000, 1, 2).selectExpr("id % 10 AS k").groupBy("k").count().collect()  # noqa: E731
        measure("the Spark job alone", plain, 5)
        fault = TaskFailure(dataset="d", failure_mode="transient")
        spark_exp = Experiment("bench", spark_job, fault, SteadyState(job_completes=True, output_equivalent=True))
        measure("complete experiment around it, 3 runs with one failed task", lambda: chaos.run(spark_exp, approved=True), 5)
        spark.stop()

    info = {
        "package": __version__,
        "python": platform.python_version(),
        "system": f"{platform.system()} {platform.release()}",
        "cpus": os.cpu_count(),
    }
    if args.out:
        args.out.write_text(json.dumps({"environment": info, "results": rows}, indent=2) + "\n", encoding="utf-8")
    print(info)
    for name, r in rows.items():
        print(f"{name:62} median {r['median_ms']:>9.2f} ms   min {r['min_ms']:>9.2f}   max {r['max_ms']:>9.2f}")


if __name__ == "__main__":
    main()
