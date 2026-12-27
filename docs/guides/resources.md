# Load and resource pressure

## Load ramp

```python
--8<-- "examples/26_load_ramp.py"
```

The workload generates `ctx.scale` rows. The ramp ends at the first failure, after the first step that is too slow, or at the total time
limit. `max_dataset_rows` caps it.

## CPU, memory and disk

```python
--8<-- "examples/10_resource_pressure.py"
```

The load comes from small helper processes with a hard deadline. They also end when the controlling process disappears. Memory load is
refused when it exceeds a quarter of the memory that is available. Limits: `max_cpu_workers`, `max_memory_mb`, `max_temporary_storage_mb`. Never use this
on a machine that others depend on.

To see how a job behaves with less, `SparkConfFault` changes allowlisted runtime SQL settings, such as the number of shuffle partitions or
the broadcast threshold, and restores them.
