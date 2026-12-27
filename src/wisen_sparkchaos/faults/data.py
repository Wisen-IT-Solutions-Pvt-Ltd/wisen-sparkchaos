"""Data faults. Each returns a derived DataFrame built from Spark expressions; the input is not modified.

Call ``fault.apply(df)`` directly, or let an experiment apply the fault to ``ctx.source(name, df)``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import Field, model_validator

from ..exceptions import ConfigurationError
from ..models import FaultCategory, Model, ResilienceCategory
from .base import Fault, register_fault

if TYPE_CHECKING:
    from ..runtime import FaultRuntime

_ROW_TYPES = {"duplicate_records", "missing_records"}
_NUMERIC = {"byte", "short", "integer", "long", "float", "double", "decimal"}
_INT_MAX = {"byte": 2**7 - 1, "short": 2**15 - 1, "integer": 2**31 - 1, "long": 2**63 - 1}


class _DataFault(Fault):
    category: ClassVar[FaultCategory] = FaultCategory.SYNTHETIC
    source: str = Field("input", description="Name given to ctx.source(); the fault applies to that input only")
    side_effects: ClassVar[str] = "none: a derived DataFrame is returned, the source is never written"

    def targets(self) -> list[str]:
        return [f"source:{self.source}"]

    def conflict_keys(self) -> list[str]:
        return []  # data faults compose in the order they are listed

    def apply(self, df: Any) -> Any:
        raise NotImplementedError

    def affected_rows(self, df: Any) -> int | None:
        """Count the rows of ``df`` that the fault changes (runs one Spark aggregation), or None."""
        return None

    def on_source(self, rt: FaultRuntime, name: str, df: Any) -> Any:
        if name != self.source or not rt.active(self):
            return df
        out = self.apply(df)
        rt.defer_activation(self, f"source:{name}", lambda: self.affected_rows(df))
        return out


def _hash_bucket(df: Any, seed: int, salt: str) -> Any:
    """Uniform number in [0, 1) from the row's content: the same row is always selected."""
    from pyspark.sql import functions as F

    cols = [F.col(_quote(f.name)) for f in df.schema.fields if "map<" not in f.dataType.simpleString()]
    return F.pmod(F.xxhash64(*cols, F.lit(f"{seed}:{salt}")), F.lit(1_000_003)) / F.lit(1_000_003.0)


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


CorruptionType = Literal[
    "null_injection",
    "invalid_numeric",
    "numeric_overflow",
    "negative_value",
    "invalid_timestamp",
    "malformed_json",
    "bad_encoding",
    "truncated_value",
    "unexpected_category",
    "duplicate_records",
    "missing_records",
]


@register_fault
class DataCorruption(_DataFault):
    """Corrupt a fraction of the rows, chosen by a seeded hash of the row content.

    Identical rows share their fate. Column-level types change values and keep the schema; the two record-level
    types (``duplicate_records``, ``missing_records``) add or remove whole rows and need no columns.
    """

    type: ClassVar[str] = "data_corruption"
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = (ResilienceCategory.DATA_QUALITY,)
    mechanism: ClassVar[str] = "Spark expressions rewrite selected values of a derived DataFrame"
    fidelity: ClassVar[str] = "real bad values in a test dataset; file-level corruption is not simulated"
    limitations: ClassVar[tuple[str, ...]] = ("map columns do not take part in row selection",)

    columns: tuple[str, ...] = ()
    corruption_types: tuple[CorruptionType, ...] = Field(min_length=1)
    fraction: float = Field(0.01, gt=0, le=1)

    @model_validator(mode="after")
    def _columns_needed(self) -> DataCorruption:
        if self.value_types and not self.columns:
            raise ValueError(f"{', '.join(self.value_types)} need at least one column")
        return self

    @property
    def value_types(self) -> list[str]:
        return [t for t in self.corruption_types if t not in _ROW_TYPES]

    def _impact(self) -> dict[str, Any]:
        return {"record_fraction": self.fraction}

    def _selected(self, df: Any, salt: str) -> Any:
        return _hash_bucket(df, self.seed, salt) < self.fraction

    def _plan(self, df: Any) -> dict[str, list[str]]:
        fields = {f.name: f.dataType.typeName() for f in df.schema.fields}
        plan: dict[str, list[str]] = {}
        for col in self.columns:
            if col not in fields:
                raise ConfigurationError(f"column {col!r} is not in the DataFrame ({', '.join(fields)})")
            usable = [t for t in self.value_types if _applies(t, fields[col])]
            if self.value_types and not usable:
                raise ConfigurationError(f"none of {self.value_types} applies to {col!r} ({fields[col]})")
            plan[col] = usable
        return plan

    def apply(self, df: Any) -> Any:
        from pyspark.sql import functions as F

        plan = self._plan(df)
        types = {f.name: f.dataType for f in df.schema.fields}
        exprs = []
        for field in df.schema.fields:
            col = F.col(_quote(field.name))
            choices = plan.get(field.name)
            if not choices:
                exprs.append(col)
                continue
            pick = F.floor(_hash_bucket(df, self.seed, f"type:{field.name}") * len(choices))
            bad = _bad_value(choices[-1], col, types[field.name])
            for i, kind in enumerate(choices[:-1]):
                bad = F.when(pick == i, _bad_value(kind, col, types[field.name])).otherwise(bad)
            exprs.append(F.when(self._selected(df, "row"), bad).otherwise(col).alias(field.name))
        # Row-level faults look at the original rows, so they are applied before values change.
        base = df
        if "missing_records" in self.corruption_types:
            base = base.filter(~self._selected(df, "missing"))
        if "duplicate_records" in self.corruption_types:
            copies = F.when(self._selected(df, "duplicate"), F.lit(2)).otherwise(F.lit(1))
            base = base.withColumn("__chaos_n", F.explode(F.sequence(F.lit(1), copies))).drop("__chaos_n")
        return base.select(*exprs)

    def affected_rows(self, df: Any) -> int | None:
        condition = None
        for salt, present in (
            ("row", bool(self.value_types)),
            ("missing", "missing_records" in self.corruption_types),
            ("duplicate", "duplicate_records" in self.corruption_types),
        ):
            if present:
                hit = self._selected(df, salt)
                condition = hit if condition is None else condition | hit
        return int(df.filter(condition).count())


def _applies(kind: str, dtype: str) -> bool:
    if kind == "null_injection":
        return True
    if kind in ("invalid_numeric", "numeric_overflow", "negative_value"):
        return dtype in _NUMERIC
    if kind == "invalid_timestamp":
        return dtype in {"timestamp", "timestamp_ntz", "date", "string"}
    return dtype == "string"


def _bad_value(kind: str, col: Any, dtype: Any) -> Any:
    from pyspark.sql import functions as F

    name = dtype.typeName()
    if kind == "null_injection":
        return F.lit(None).cast(dtype)
    if kind == "invalid_numeric":
        return F.lit("NaN").cast(dtype) if name in ("float", "double") else F.lit(-1).cast(dtype)
    if kind == "numeric_overflow":
        if name in _INT_MAX:
            return F.lit(_INT_MAX[name]).cast(dtype)
        if name == "decimal":
            digits = "9" * (dtype.precision - dtype.scale) or "0"
            return F.lit(f"{digits}.{'9' * dtype.scale}" if dtype.scale else digits).cast(dtype)
        return F.lit(3.4e38 if name == "float" else 1.7e308).cast(dtype)
    if kind == "negative_value":
        return -F.abs(col) - F.lit(1).cast(dtype) if name in ("float", "double") else F.lit(-1).cast(dtype)
    if kind == "invalid_timestamp":
        return F.lit("9999-99-99T99:99:99") if name == "string" else F.lit("0001-01-01").cast(dtype)
    if kind == "malformed_json":
        return F.concat(F.lit('{"broken": '), F.coalesce(col, F.lit("")))
    if kind == "bad_encoding":
        return F.concat(F.lit("\ufffd\ufffd"), F.coalesce(col, F.lit("")))
    if kind == "truncated_value":
        half = F.greatest(F.lit(1), F.floor(F.length(col) / 2).cast("int"))
        return col.substr(F.lit(1), half)
    return F.lit("__UNEXPECTED__")


@register_fault
class SkewFault(_DataFault):
    """Concentrate a key column. The number of rows never changes.

    ``intensity`` is the expected fraction of rows whose key is redrawn:

    * ``hot_key``: redrawn rows all get one key (``hot_key``, or the smallest existing key);
    * ``null_keys``: redrawn rows get a null key;
    * ``zipf``: redrawn rows get the key of rank r (keys sorted ascending, at most ``max_keys``), where r follows a
      bounded Pareto distribution with density proportional to r ** -exponent, the continuous form of Zipf's law.
    """

    type: ClassVar[str] = "data_skew"
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = (ResilienceCategory.SHUFFLE,)
    mechanism: ClassVar[str] = "a seeded random draw replaces keys in a derived DataFrame"
    fidelity: ClassVar[str] = "real skew in joins, shuffles and aggregations of the test run"
    limitations: ClassVar[tuple[str, ...]] = (
        "the draw depends on the input partitioning, so repartitioning the input changes which rows are redrawn",
        "results of the job change by design, so compare row counts or invariants, not exact output",
    )

    column: str
    distribution: Literal["hot_key", "zipf", "null_keys"] = "hot_key"
    intensity: float = Field(0.5, gt=0, le=1)
    exponent: float = Field(1.5, gt=1, le=5)
    hot_key: str | int | float | None = None
    max_keys: int = Field(1000, ge=2, le=100_000)

    def _impact(self) -> dict[str, Any]:
        return {"record_fraction": self.intensity}

    def apply(self, df: Any) -> Any:
        from pyspark.sql import functions as F

        if self.column not in df.columns:
            raise ConfigurationError(f"column {self.column!r} is not in the DataFrame ({', '.join(df.columns)})")
        col, dtype = F.col(_quote(self.column)), df.schema[self.column].dataType
        redrawn = F.rand(self.seed) < self.intensity
        if self.distribution == "null_keys":
            return df.withColumn(self.column, F.when(redrawn, F.lit(None).cast(dtype)).otherwise(col))
        if self.distribution == "hot_key":
            hot = self.hot_key
            if hot is None:
                hot = df.agg(F.min(col)).first()[0]
                if hot is None:
                    return df
            return df.withColumn(self.column, F.when(redrawn, F.lit(hot).cast(dtype)).otherwise(col))
        keys = [r[0] for r in df.select(col).where(col.isNotNull()).distinct().orderBy(col).limit(self.max_keys).collect()]
        if len(keys) < 2:
            return df
        n, s = float(len(keys)), self.exponent
        u = F.rand(self.seed + 1)
        rank = F.pow(1 - u * (1 - F.pow(F.lit(n + 1), F.lit(1 - s))), F.lit(1 / (1 - s)))
        rank = F.least(F.greatest(F.floor(rank), F.lit(1)), F.lit(int(n))).cast("int")
        ranked = df.sparkSession.createDataFrame(
            [(i + 1, k) for i, k in enumerate(keys)], f"__chaos_rank int, __chaos_key {dtype.simpleString()}"
        )
        marked = df.withColumn("__chaos_r", F.when(redrawn, rank))
        joined = marked.join(F.broadcast(ranked), F.col("__chaos_r") == F.col("__chaos_rank"), "left")
        value = F.when(F.col("__chaos_r").isNotNull(), F.col("__chaos_key")).otherwise(col)
        return joined.withColumn(self.column, value).select(*[F.col(_quote(c)) for c in df.columns])

    def affected_rows(self, df: Any) -> int | None:
        from pyspark.sql import functions as F

        return int(df.select((F.rand(self.seed) < self.intensity).alias("hit")).where("hit").count())


def skew_ratio(df: Any, column: str) -> dict[str, float]:
    """Key concentration measured by one aggregation: largest and median rows per key, and their ratio."""
    from pyspark.sql import functions as F

    counts = df.groupBy(F.col(_quote(column)).alias("k")).agg(F.count(F.lit(1)).alias("n"))
    row = counts.agg(
        F.max("n").alias("top"), F.percentile_approx("n", 0.5).alias("median"), F.count(F.lit(1)).alias("keys"),
        F.sum("n").alias("rows"),
    ).first()  # fmt: skip
    top, median, rows = float(row["top"] or 0), float(row["median"] or 0), float(row["rows"] or 0)
    return {
        "max_rows_per_key": top,
        "median_rows_per_key": median,
        "ratio": top / median if median else 0.0,
        "top_key_share": top / rows if rows else 0.0,
        "keys": float(row["keys"]),
    }


class SchemaChange(Model):
    """One schema change. Nested struct fields are addressed with dots (``address.city``) for ``drop_column``."""

    operation: Literal["add_column", "drop_column", "rename_column", "change_type", "reorder_columns"]
    column: str = ""
    new_name: str | None = None
    target_type: str | None = None

    @model_validator(mode="after")
    def _complete(self) -> SchemaChange:
        if self.operation != "reorder_columns" and not self.column:
            raise ValueError(f"{self.operation} needs 'column'")
        if self.operation == "rename_column" and not self.new_name:
            raise ValueError("rename_column needs 'new_name'")
        if self.operation == "change_type" and not self.target_type:
            raise ValueError("change_type needs 'target_type'")
        return self


_WIDENING = {
    ("tinyint", "smallint"), ("tinyint", "int"), ("tinyint", "bigint"), ("smallint", "int"), ("smallint", "bigint"),
    ("int", "bigint"), ("float", "double"), ("int", "double"), ("date", "timestamp_ntz"),
}  # fmt: skip


@register_fault
class SchemaDrift(_DataFault):
    """Apply upstream schema changes to a derived dataset."""

    type: ClassVar[str] = "schema_drift"
    resilience: ClassVar[tuple[ResilienceCategory, ...]] = (ResilienceCategory.SCHEMA,)
    mechanism: ClassVar[str] = "columns of a derived DataFrame are added, dropped, renamed, reordered or cast"
    fidelity: ClassVar[str] = "what the job sees when a producer changes its schema; table-format evolution is not run"

    changes: tuple[SchemaChange, ...] = Field(min_length=1)

    def _impact(self) -> dict[str, Any]:
        return {"record_fraction": 1.0}

    def apply(self, df: Any) -> Any:
        from pyspark.sql import functions as F

        for ch in self.changes:
            root, _, rest = ch.column.partition(".")
            if ch.operation == "reorder_columns":
                df = df.select(*[F.col(_quote(c)) for c in reversed(df.columns)])
                continue
            if ch.operation == "add_column":
                if ch.column in df.columns:
                    raise ConfigurationError(f"column {ch.column!r} already exists")
                df = df.withColumn(ch.column, F.lit(None).cast(ch.target_type or "string"))
                continue
            known = ch.column in df.columns
            if not known and not (rest and root in df.columns and ch.operation == "drop_column"):
                raise ConfigurationError(f"column {ch.column!r} is not in the DataFrame ({', '.join(df.columns)})")
            if ch.operation == "drop_column":
                df = df.drop(ch.column) if known else df.withColumn(root, F.col(_quote(root)).dropFields(rest))
            elif ch.operation == "rename_column":
                df = df.withColumnRenamed(ch.column, str(ch.new_name))
            else:
                df = df.withColumn(ch.column, F.col(_quote(ch.column)).cast(str(ch.target_type)))
        return df

    def affected_rows(self, df: Any) -> int | None:
        return len(df.take(1))  # every row is affected; this only establishes that there is one

    def classify(self, schema: Any = None) -> list[dict[str, str]]:
        """Label each change as compatible, potentially_incompatible or breaking for by-name consumers."""
        types = {f.name: f.dataType.simpleString() for f in schema.fields} if schema is not None else {}
        out = []
        for ch in self.changes:
            if ch.operation == "add_column":
                label, why = "compatible", "consumers that select by name ignore a new nullable column"
            elif ch.operation == "reorder_columns":
                label, why = "potentially_incompatible", "consumers that read by position (insertInto, union) break"
            elif ch.operation == "change_type":
                pair = (types.get(ch.column, "?"), str(ch.target_type))
                widening = pair in _WIDENING
                label = "potentially_incompatible" if widening else "breaking"
                why = f"{pair[0]} to {pair[1]} is {'a widening' if widening else 'not a lossless widening'} change"
            else:
                label, why = "breaking", "consumers that select the old name fail"
            out.append({"operation": ch.operation, "column": ch.column, "classification": label, "reason": why})
        return out
