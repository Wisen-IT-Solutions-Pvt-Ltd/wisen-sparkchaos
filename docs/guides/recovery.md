# Interruptions, checkpoints and recovery objectives

```python
--8<-- "examples/04_checkpoint_recovery.py"
```

`ctx.checkpoint` writes its completion marker last and records file sizes. Anything unfinished or truncated is rebuilt. If you have your own
checkpoint code, write it to `ctx.artifacts` and test it with the same fault: `CheckpointFault(artifact="my-file.parquet", ...)`. An artifact
name is always resolved inside the directory of the current run, so real checkpoints cannot be damaged.

## Killing a real driver

`DriverKill` runs your script as a child process and kills its process tree when a marker file appears:

```python
--8<-- "examples/08_driver_kill.py"
```

## RTO and RPO

```python
--8<-- "examples/07_rto_and_rpo.py"
```

Recovery time is measured from the first activation to the end of recovery. The recovery point is only known if the job reports it with
`ctx.record_recovery_point`; otherwise the objective is inconclusive. These are measurements of one run in a test environment.
