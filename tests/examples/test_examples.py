"""Every script in examples/ must run to completion."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.examples
EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


def _run(*args: str) -> None:
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "COLUMNS": "120"}
    r = subprocess.run(
        [sys.executable, *args], cwd=EXAMPLES, env=env, capture_output=True, text=True, encoding="utf-8", timeout=600
    )
    assert r.returncode == 0, f"{args} failed:\n{r.stdout[-2000:]}\n{r.stderr[-3000:]}"


@pytest.mark.parametrize("script", sorted(p.name for p in EXAMPLES.glob("[0-9][0-9]_*.py")))
def test_example(script: str) -> None:
    if script >= "20":
        from conftest import require_spark

        require_spark()
    _run(script)


def test_pytest_example() -> None:
    from conftest import plugin_args

    _run("-m", "pytest", "-q", *plugin_args(), "-p", "no:cacheprovider", "test_with_pytest.py")
