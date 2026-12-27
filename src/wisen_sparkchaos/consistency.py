"""Output consistency and duplicate detection. All comparisons run as Spark aggregations; samples are bounded."""

from __future__ import annotations

import math
from collections import Counter
from typing import Any, Literal

from pydantic import Field

from .exceptions import ConfigurationError
from .models import Model
from .sparkio import is_dataframe

Method = Literal["exact", "keyed", "fingerprint"]


class ComparePolicy(Model):
    """How two outputs are compared.

    * ``exact``: equal multisets of rows (row order is ignored, duplicates count);
    * ``keyed``: rows are matched by ``keys`` and numeric columns may differ by ``numeric_tolerance`` (absolute);
    * ``fingerprint``: row count plus a sum of 64-bit row hashes. Cheap but probabilistic: a match is very
      strong evidence, not proof.
    """

    method: Method = "exact"
    keys: tuple[str, ...] = ()
    numeric_tolerance: float = Field(0.0, ge=0)
    ignore_columns: tuple[str, ...] = ()
    sample_rows: int = Field(5, ge=0, le=100)


class ConsistencyReport(Model):
    equivalent: bool | None
    method: str
    exact: bool = Field(description="False when the method is probabilistic or uses a tolerance")
    schema_equal: bool | None = None
    schema_differences: list[str] = Field(default_factory=list)
    baseline_rows: int | None = None
    candidate_rows: int | None = None
    missing_rows: int | None = None
    unexpected_rows: int | None = None
    duplicate_rows: int | None = Field(None, description="Unexpected rows that are extra copies of a baseline row or key")
    changed_rows: int | None = None
    changed_columns: dict[str, int] = Field(default_factory=dict)
    samples: dict[str, list[str]] = Field(default_factory=dict)
    note: str = ""

    def assert_equivalent(self) -> None:
        """Raise AssertionError unless the two evaluated outputs are equivalent under the declared policy."""
        if self.equivalent is not True:
            raise AssertionError(self.describe())

    def describe(self) -> str:
        state = {True: "equivalent", False: "different", None: "not comparable"}[self.equivalent]
        parts = [f"outputs are {state} ({self.method})"]
        for label, n in (
            ("missing", self.missing_rows),
            ("unexpected", self.unexpected_rows),
            ("duplicated", self.duplicate_rows),
            ("changed", self.changed_rows),
        ):
            if n:
                parts.append(f"{n} {label} row(s)")
        return "; ".join(parts + self.schema_differences[:5] + ([self.note] if self.note else []))


class ConsistencyValidator:
    """Compare a baseline output with the output of a fault or recovery run."""

    def compare(
        self,
        baseline: Any,
        candidate: Any,
        keys: list[str] | tuple[str, ...] = (),
        numeric_tolerance: float = 0.0,
        method: Method | None = None,
        ignore_columns: list[str] | tuple[str, ...] = (),
    ) -> ConsistencyReport:
        policy = ComparePolicy(
            method=method or ("keyed" if keys else "exact"),
            keys=tuple(keys),
            numeric_tolerance=numeric_tolerance,
            ignore_columns=tuple(ignore_columns),
        )
        return compare(baseline, candidate, policy)


def compare(baseline: Any, candidate: Any, policy: ComparePolicy) -> ConsistencyReport:
    if isinstance(baseline, dict) and any(is_dataframe(v) for v in baseline.values()):
        return _compare_many(baseline, candidate, policy)
    if is_dataframe(baseline) != is_dataframe(candidate):
        return ConsistencyReport(equivalent=False, method=policy.method, exact=True, note="the output type changed")
    if not is_dataframe(baseline):
        same = _values_equal(baseline, candidate, policy.numeric_tolerance)
        diff: dict[str, Any] = _list_diff(baseline, candidate)
        # Plain sequences are ordered, unlike the rows of a DataFrame.
        reordered = not same and diff and not diff["missing_rows"] and not diff["unexpected_rows"]
        return ConsistencyReport(
            equivalent=same, method="value", exact=policy.numeric_tolerance == 0, **diff,
            note="the same elements in a different order; return a DataFrame or a sorted list if order does not matter"
            if reordered else "",
        )  # fmt: skip
    return _compare_frames(baseline, candidate, policy)


def _compare_many(baseline: dict[str, Any], candidate: Any, policy: ComparePolicy) -> ConsistencyReport:
    if not isinstance(candidate, dict) or set(candidate) != set(baseline):
        return ConsistencyReport(equivalent=False, method=policy.method, exact=True, note="the set of outputs changed")
    total: dict[str, Any] = {
        "baseline_rows": 0, "candidate_rows": 0, "missing_rows": 0, "unexpected_rows": 0, "duplicate_rows": 0,
        "changed_rows": 0,
    }  # fmt: skip
    reports = {name: compare(baseline[name], candidate[name], policy) for name in sorted(baseline)}
    for field in total:
        values = [getattr(r, field) for r in reports.values()]
        total[field] = None if any(v is None for v in values) else sum(values)
    states = [r.equivalent for r in reports.values()]
    return ConsistencyReport(
        equivalent=False if False in states else None if None in states else True,
        method=policy.method,
        exact=all(r.exact for r in reports.values()),
        schema_equal=all(r.schema_equal is not False for r in reports.values()),
        schema_differences=[f"{n}: {d}" for n, r in reports.items() for d in r.schema_differences],
        note="; ".join(f"{n}: {r.describe()}" for n, r in reports.items() if r.equivalent is not True),
        **total,
    )


def _values_equal(a: Any, b: Any, tolerance: float) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) or math.isnan(b):
            return math.isnan(a) and math.isnan(b)
        return a == b or abs(a - b) <= tolerance
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_values_equal(a[k], b[k], tolerance) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_values_equal(x, y, tolerance) for x, y in zip(a, b, strict=True))
    return bool(a == b)


def _list_diff(a: Any, b: Any) -> dict[str, int]:
    """Multiset differences for plain lists, so that pure-Python workloads get row counts as well."""
    if not isinstance(a, (list, tuple)) or not isinstance(b, (list, tuple)):
        return {}
    ca, cb = Counter(map(repr, a)), Counter(map(repr, b))
    extra = cb - ca
    return {
        "baseline_rows": len(a),
        "candidate_rows": len(b),
        "missing_rows": sum((ca - cb).values()),
        "unexpected_rows": sum(extra.values()),
        "duplicate_rows": sum(n for k, n in extra.items() if k in ca),
    }


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _comparable(field: Any) -> Any:
    """An expression that can be grouped and hashed: maps become sorted entry arrays, -0.0 becomes 0.0."""
    from pyspark.sql import functions as F

    col, kind = F.col(_q(field.name)), field.dataType.typeName()
    if kind == "map":
        return F.array_sort(F.map_entries(col)).alias(field.name)
    if "map<" in field.dataType.simpleString():
        return F.to_json(F.struct(col)).alias(field.name)
    if kind in ("float", "double"):
        return (col + F.lit(0.0).cast(field.dataType)).alias(field.name)
    return col


def _compare_frames(left: Any, right: Any, policy: ComparePolicy) -> ConsistencyReport:
    from pyspark.sql import functions as F

    ignore = set(policy.ignore_columns)
    lf = {f.name: f for f in left.schema.fields if f.name not in ignore}
    rf = {f.name: f for f in right.schema.fields if f.name not in ignore}
    diffs = [f"column {n} is missing" for n in lf if n not in rf]
    diffs += [f"column {n} is new" for n in rf if n not in lf]
    diffs += [
        f"column {n}: {lf[n].dataType.simpleString()} became {rf[n].dataType.simpleString()}"
        for n in lf
        if n in rf and lf[n].dataType.simpleString() != rf[n].dataType.simpleString()
    ]
    base: dict[str, Any] = {
        "method": policy.method,
        "exact": policy.method != "fingerprint" and policy.numeric_tolerance == 0,
        "schema_equal": not diffs,
        "schema_differences": diffs,
    }
    if diffs:
        return ConsistencyReport(
            equivalent=False, baseline_rows=left.count(), candidate_rows=right.count(), note="schemas differ", **base
        )
    names = list(lf)
    left, right = left.select(*[_comparable(lf[n]) for n in names]), right.select(*[_comparable(rf[n]) for n in names])
    if policy.method == "fingerprint":
        return _fingerprints(left, right, base)
    if policy.method == "keyed" or policy.keys:
        return _keyed(left, right, lf, policy, {**base, "method": "keyed"})

    # Exact multiset comparison: one count per distinct row on each side.
    if policy.numeric_tolerance:
        base["note"] = "numeric_tolerance needs keys to match rows, so an exact comparison was made"
        base["exact"] = True
    one, zero = F.lit(1), F.lit(0)
    both = left.select("*", one.alias("__l"), zero.alias("__r")).unionByName(
        right.select("*", zero.alias("__l"), one.alias("__r"))
    )
    counts = both.groupBy(*[F.col(_q(n)) for n in names]).agg(F.sum("__l").alias("__l"), F.sum("__r").alias("__r"))
    diff = F.col("__l") - F.col("__r")
    row = counts.agg(
        F.sum("__l").alias("lr"), F.sum("__r").alias("rr"),
        F.sum(F.greatest(diff, zero)).alias("missing"), F.sum(F.greatest(-diff, zero)).alias("extra"),
        F.sum(F.when((F.col("__l") > 0) & (diff < 0), -diff).otherwise(0)).alias("dup"),
    ).first()  # fmt: skip
    missing, extra = int(row["missing"] or 0), int(row["extra"] or 0)
    samples = {}
    if policy.sample_rows and (missing or extra):
        for label, cond in (("missing", diff > 0), ("unexpected", diff < 0)):
            rows = counts.where(cond).select(*[F.col(_q(n)) for n in names]).limit(policy.sample_rows).collect()
            samples[label] = [_show(r) for r in rows]
    return ConsistencyReport(
        equivalent=missing == 0 and extra == 0,
        baseline_rows=int(row["lr"] or 0),
        candidate_rows=int(row["rr"] or 0),
        missing_rows=missing,
        unexpected_rows=extra,
        duplicate_rows=int(row["dup"] or 0),
        samples=samples,
        **base,
    )


def _show(row: Any) -> str:
    from .security import redact, redact_text

    return redact_text(str(redact(row.asDict(recursive=True))), 300)


def _fingerprints(left: Any, right: Any, base: dict[str, Any]) -> ConsistencyReport:
    from pyspark.sql import functions as F

    def summary(df: Any) -> tuple[int, Any]:
        h = F.xxhash64(*[F.col(_q(c)) for c in df.columns]).cast("decimal(38,0)")
        r = df.agg(F.count(F.lit(1)).alias("n"), F.sum(h).alias("h")).first()
        return int(r["n"]), r["h"]

    (ln, lh), (rn, rh) = summary(left), summary(right)
    return ConsistencyReport(
        equivalent=ln == rn and lh == rh, baseline_rows=ln, candidate_rows=rn,
        note="probabilistic comparison by row hashes", **base,
    )  # fmt: skip


def _keyed(left: Any, right: Any, fields: dict[str, Any], policy: ComparePolicy, base: dict[str, Any]) -> ConsistencyReport:
    from pyspark.sql import functions as F

    keys = list(policy.keys)
    unknown = [k for k in keys if k not in fields]
    if unknown or not keys:
        raise ConfigurationError(f"keyed comparison needs existing key columns; unknown: {unknown or 'none given'}")
    dup = DuplicateDetector().compare(left, right, keys)
    counts = {
        "baseline_rows": dup.baseline_rows, "candidate_rows": dup.candidate_rows, "missing_rows": dup.missing,
        "unexpected_rows": dup.unexpected, "duplicate_rows": dup.fault_induced,
    }  # fmt: skip
    if dup.baseline_duplicates:
        note = f"{dup.baseline_duplicates} baseline row(s) share a key, so values cannot be matched row by row"
        return ConsistencyReport(equivalent=None, note=note, **counts, **base)
    values = [n for n in fields if n not in keys]
    a = left.select(*[F.col(_q(n)).alias(f"l_{i}") for i, n in enumerate(keys + values)])
    b = right.select(*[F.col(_q(n)).alias(f"r_{i}") for i, n in enumerate(keys + values)])
    cond = F.lit(True)
    for i in range(len(keys)):
        cond = cond & F.col(f"l_{i}").eqNullSafe(F.col(f"r_{i}"))
    joined = a.join(b, cond, "inner")
    changed = []
    for j, name in enumerate(values, start=len(keys)):
        x, y = F.col(f"l_{j}"), F.col(f"r_{j}")
        differs = ~x.eqNullSafe(y)
        if policy.numeric_tolerance and fields[name].dataType.typeName() in ("float", "double", "decimal"):
            close = F.coalesce(F.abs(x - y) <= F.lit(policy.numeric_tolerance), F.lit(False))
            differs = differs & ~close
        changed.append(differs)
    aggs = [F.sum(d.cast("int")).alias(f"c{i}") for i, d in enumerate(changed)]
    anyrow = F.lit(False)
    for d in changed:
        anyrow = anyrow | d
    row = joined.agg(F.sum(anyrow.cast("int")).alias("rows"), *aggs).first()
    n_changed = int(row["rows"] or 0)
    ok = n_changed == 0 and not dup.missing and not dup.unexpected
    return ConsistencyReport(
        equivalent=ok,
        changed_rows=n_changed,
        changed_columns={n: int(row[f"c{i}"]) for i, n in enumerate(values) if row[f"c{i}"]},
        **counts,
        **base,
    )


class DuplicateReport(Model):
    keys: list[str]
    baseline_rows: int
    candidate_rows: int
    baseline_duplicates: int = Field(description="Rows beyond the first per key that the baseline already had")
    fault_induced: int = Field(description="Copies of baseline keys beyond the baseline count")
    missing: int
    unexpected: int = Field(description="Rows beyond the baseline count, including keys the baseline never had")

    @property
    def clean(self) -> bool:
        return not (self.fault_induced or self.missing or self.unexpected)


class DuplicateDetector:
    """Compare row counts per key, so duplicates that the baseline already contained are not blamed on the fault."""

    def compare(self, baseline: Any, candidate: Any, keys: list[str] | tuple[str, ...]) -> DuplicateReport:
        from pyspark.sql import functions as F

        cols = [F.col(_q(k)) for k in keys]
        one, zero = F.lit(1), F.lit(0)
        both = baseline.select(*cols, one.alias("__l"), zero.alias("__r")).unionByName(
            candidate.select(*cols, zero.alias("__l"), one.alias("__r"))
        )
        per_key = both.groupBy(*cols).agg(F.sum("__l").alias("l"), F.sum("__r").alias("r"))
        l, r = F.col("l"), F.col("r")
        row = per_key.agg(
            F.sum(l).alias("lr"), F.sum(r).alias("rr"),
            F.sum(F.greatest(l - 1, zero)).alias("legit"),
            F.sum(F.when(l > 0, F.greatest(r - l, zero)).otherwise(0)).alias("dup"),
            F.sum(F.greatest(l - r, zero)).alias("missing"),
            F.sum(F.greatest(r - l, zero)).alias("unexpected"),
        ).first()  # fmt: skip
        return DuplicateReport(
            keys=list(keys), baseline_rows=int(row["lr"] or 0), candidate_rows=int(row["rr"] or 0),
            baseline_duplicates=int(row["legit"] or 0), fault_induced=int(row["dup"] or 0),
            missing=int(row["missing"] or 0), unexpected=int(row["unexpected"] or 0),
        )  # fmt: skip
