"""Generous budgets that catch accidental slowness, not benchmarks."""

from __future__ import annotations

import subprocess
import sys
import time

import pytest

from wisen_sparkchaos import Experiment, ServiceFault

pytestmark = pytest.mark.performance


def test_experiment_and_plan_budget(chaos):
    exp = Experiment("p", lambda ctx: ctx.call("a", lambda: 1), ServiceFault(target="a"))
    chaos.run(exp, approved=True)
    t0 = time.perf_counter()
    for _ in range(5):
        chaos.run(exp, approved=True)
    assert (time.perf_counter() - t0) / 5 < 5
    t0 = time.perf_counter()
    chaos.plan(exp)
    assert time.perf_counter() - t0 < 2


def test_import_budget():
    code = "import time; t=time.perf_counter(); import wisen_sparkchaos; print(time.perf_counter()-t)"
    assert float(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout) < 1
