"""Invariants that must hold for arbitrary input."""

from __future__ import annotations

from collections import Counter

import pytest

pytest.importorskip("hypothesis")
from hypothesis import given, settings
from hypothesis import strategies as st

from wisen_sparkchaos import RetryPolicy, SafetyPolicy
from wisen_sparkchaos.consistency import ConsistencyValidator
from wisen_sparkchaos.security import redact

settings.register_profile("p", deadline=None, max_examples=60)
settings.load_profile("p")
json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=20),
    lambda c: st.lists(c, max_size=4) | st.dictionaries(st.text(max_size=8), c, max_size=4),
    max_leaves=12,
)


@given(st.lists(st.integers(0, 5), max_size=20), st.lists(st.integers(0, 5), max_size=20))
def test_comparison_counts_match_multiset_difference(a, b):
    r = ConsistencyValidator().compare(a, b)
    ca, cb = Counter(a), Counter(b)
    assert r.equivalent is (a == b)
    assert bool(r.note) is (a != b and ca == cb)
    assert r.missing_rows == sum((ca - cb).values())
    assert r.unexpected_rows == sum((cb - ca).values())


@given(json_values)
def test_redaction_is_idempotent(value):
    assert redact(redact(value)) == redact(value)


policies = st.builds(
    SafetyPolicy,
    max_affected_partitions=st.integers(0, 50), max_affected_executors=st.integers(0, 50), max_duration_seconds=st.floats(1, 1000),
    allow_environment_faults=st.booleans(), allow_infrastructure_faults=st.booleans(), require_approval=st.booleans(),
)  # fmt: skip


@given(policies, policies)
def test_tightening_is_commutative_and_never_looser(a, b):
    t = a.tightened_by(b)
    assert t == b.tightened_by(a) and t.tightened_by(a) == t
    for name in ("max_affected_partitions", "max_affected_executors", "max_duration_seconds"):
        assert getattr(t, name) == min(getattr(a, name), getattr(b, name))
    assert t.allow_environment_faults <= a.allow_environment_faults and t.require_approval >= a.require_approval


@given(st.integers(1, 8), st.integers(0, 10))
def test_retry_policy_attempts(limit, failures):
    calls = []

    def fn():
        calls.append(1)
        if len(calls) <= failures:
            raise TimeoutError
        return "ok"

    try:
        assert RetryPolicy(max_attempts=limit, initial_delay=0.001).run(fn, sleep=lambda s: None) == "ok"
    except TimeoutError:
        assert failures >= limit
    assert len(calls) == min(limit, failures + 1)
