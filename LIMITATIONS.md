# Limitations

## Not supported

- **Clusters managed by Kubernetes, YARN or a cloud service.** Synthetic faults run on any classic Spark session whose master
  you allow, but worker events are written to a directory that driver and workers must share. Without a shared file system the
  activation cannot be confirmed and the result is inconclusive. Real executor kill works on `local-cluster` only.
- **Spark Connect.** The package needs a classic `SparkContext` for job groups, metrics and executor control.
- **Kafka.** Streaming experiments replay JSON files, one file per micro-batch. Offsets, consumer groups and brokers are not
  simulated.
- **Docker, AWS, Azure, Google Cloud, OpenTelemetry and PDF reports.** No adapters exist.
- **JVM-level faults**, such as failures inside shuffle code, broadcast or the memory manager.

## Fidelity

- A simulated executor loss fails selected task attempts. It does not remove shuffle files, cached blocks or capacity.
- Storage faults act on calls wrapped in `ctx.call`. They do not affect Spark's own readers and writers.
- `InterruptionFault(mode="memory_error")` raises a `MemoryError` in the driver program. No memory is exhausted.
- Skew faults change keys, so aggregated results change by design. Check row counts or invariants instead of exact output.
- `DependencyFault` acts on `ctx.require`. An ordinary `import` statement is not affected.

## Measurements

- `recovery_seconds` runs from the first recorded activation to the last recorded recovery. For tasks that means the successful
  attempt of the same partition; for a failed run, the end of the restart. It includes the time your job needs anyway.
- Spill, shuffle and garbage collection values need the Spark UI (`spark.ui.enabled=true`). Without it they are reported as not
  measured.
- Per-run task counters do not include Structured Streaming jobs, which run on Spark's own stream thread.
- Runs of less than about a second are too noisy for runtime hypotheses. A rule warns about that.
- A fingerprint comparison can in theory miss a difference. Exact comparison is the default.
- Outputs are kept for the comparison with `localCheckpoint`, or as temporary Parquet files when executors are killed. Both need
  space for every output of every run.

## Operation

- One store runs one experiment at a time.
- The history is a local SQLite file. Do not place it on a network share.
- Plugins and workload modules are trusted code.
- Memory pressure and driver kill need `psutil`.
- `ToxiproxyController` is tested against a stub of the HTTP interface, not against a Toxiproxy server.
- The AI providers are tested with stub clients, not with the real services.

A pass shows that this workload survived this fault in this environment. It does not certify a production system.
