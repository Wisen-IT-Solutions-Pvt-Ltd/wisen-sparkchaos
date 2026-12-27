"""pytest integration: a ``spark_chaos`` fixture and a ``chaos`` marker.

    @pytest.mark.chaos(ServiceFault(target="api", failures=2), max_call_attempts=3)
    def test_orders(ctx):
        return load_orders(ctx)

The marked test function is the workload. Its keyword arguments are :class:`SteadyState` fields. It runs as an experiment:
two baseline runs, one run with the fault, and the test passes only if every hypothesis passes. If a fixture named
``spark`` exists it provides the session. The package is imported only when one of the two is used.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

_OPTIONS = ("restart", "compare", "timeout_seconds", "baseline_runs", "warmup_runs", "seed")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "chaos(*faults, **expectations): run the test function as a chaos experiment")


@pytest.fixture
def spark_chaos(request: pytest.FixtureRequest, tmp_path: Any) -> Iterator[Any]:
    """A :class:`SparkChaos` with a temporary history, bound to the ``spark`` fixture if there is one."""
    from .chaos import SparkChaos

    try:
        spark = request.getfixturevalue("spark")
    except pytest.FixtureLookupError as exc:
        if exc.argname != "spark":
            raise
        spark = None
    chaos = SparkChaos(spark, store=tmp_path / "sparkchaos")
    yield chaos
    chaos.store.close()


@pytest.fixture
def ctx(request: pytest.FixtureRequest) -> Any:
    """Placeholder that is replaced by the real context in tests marked with ``chaos``."""
    if request.node.get_closest_marker("chaos") is None:
        pytest.fail("the ctx fixture needs @pytest.mark.chaos(...)")
    return None


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem: pytest.Function) -> object | None:
    marker = pyfuncitem.get_closest_marker("chaos")
    if marker is None:
        return None
    from .experiment import Experiment
    from .hypotheses import SteadyState

    if not marker.args:
        pytest.fail("@pytest.mark.chaos needs at least one fault")
    kwargs = dict(marker.kwargs)
    options = {k: kwargs.pop(k) for k in _OPTIONS if k in kwargs}
    expected = kwargs or {"job_completes": True, "output_equivalent": True}
    chaos = pyfuncitem._request.getfixturevalue("spark_chaos")
    names = pyfuncitem._fixtureinfo.argnames
    fixtures = {n: pyfuncitem.funcargs[n] for n in names if n != "ctx"}
    function = pyfuncitem.obj

    def workload(ctx: Any) -> Any:
        return function(**fixtures, **({"ctx": ctx} if "ctx" in names else {}))

    exp = Experiment(pyfuncitem.name, workload, list(marker.args), SteadyState(**expected), **options)
    result = chaos.run(exp, approved=True)
    result.assert_hypotheses_passed()
    result.assert_cleanup_complete()
    return True
