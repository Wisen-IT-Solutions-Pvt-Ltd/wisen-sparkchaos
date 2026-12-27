"""Chaos experiments as ordinary tests: python -m pytest examples/test_with_pytest.py"""

import pytest

from wisen_sparkchaos import RetryPolicy, ServiceFault


@pytest.mark.chaos(ServiceFault(target="orders-api", mode="timeout", failures=2), job_completes=True, max_call_attempts=3)
def test_orders_survive_a_timeout(ctx):
    retry = RetryPolicy(max_attempts=3, initial_delay=0.01)
    return retry.run(lambda: ctx.call("orders-api", lambda: [1, 2, 3]))


def test_history_is_empty_at_the_start(spark_chaos):
    assert spark_chaos.store.history() == []
