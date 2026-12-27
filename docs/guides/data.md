# Bad data, skew and schema drift

Data faults change a derived copy of what you pass to `ctx.source`. The original DataFrame, table or file is never written.

## Corrupt records

```python
--8<-- "examples/22_bad_records.py"
```

`SteadyState(fails_with="...")` is the way to say "this job must refuse bad input". If a job completes with a different output and has no
check that would notice, rule `DAT003` reports it. The [fault reference](../reference/faults.md) lists all corruption types.

## Skew

```python
SkewFault(source="clicks", column="user_id", distribution="hot_key", intensity=0.5)
```

`hot_key` moves the given share of rows to one key, `zipf` draws keys from a Zipf distribution, `null_keys` sets keys to null. The number of
rows does not change, but aggregated results do. Use checks on row counts instead of `output_equivalent`. `skew_ratio(df, column)` measures
the largest key against the average.

On a laptop, skew is visible in row distribution and spill long before it is visible in run time.

## Schema drift

```python
SchemaDrift(source="customers", changes=[{"operation": "rename_column", "column": "id", "new_name": "customer_id"}])
```

Operations: `add_column`, `drop_column` (nested fields as `address.city`), `rename_column`, `change_type`, `reorder_columns`.
`drift.classify(df.schema)` says which changes are compatible for readers that select by name.

## Views

`ViewFault(view="prices")` leaves out a view that the job creates through `ctx.view`. `mode="empty"` creates it without rows, which is the more
dangerous case because nothing fails.
