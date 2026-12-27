# Safety

This page explains what can happen when you run an experiment, and what the package does to keep it small.

## Fault categories

| Category | What it touches | Default |
|---|---|---|
| `synthetic` | derived DataFrames and task attempts of the test workload | allowed |
| `application` | instrumented calls, boundaries and files of the current run | allowed |
| `environment` | real child processes, CPU, memory, disk, a local TCP proxy | needs `allow_environment_faults` |
| `infrastructure` | an executor of the current `local-cluster` session | needs `allow_infrastructure_faults` |

Resource pressure and executor kill affect more than the experiment itself, so their approval must also repeat the
environment name (`confirm_environment`). Driver kill ends only a process that the experiment started, and network faults
act only on endpoints that you registered.

## What always holds

1. **Production is refused.** An environment with `production: true`, or whose name contains `prod`, `production`, `prd` or
   `live` as a word, is rejected. `allow_production` cannot be set to true. Names such as `nonprod` and `pre-prod` are fine.
2. **Remote masters are refused** unless they are listed in `allowed_masters`.
3. **A plan comes first.** It lists targets, the largest planned impact and each check. Planning starts nothing.
4. **Approval is specific.** It is bound to the fingerprint of one plan, expires (one hour by default) and works once. The
   checks run again at the start.
5. **Limits only tighten.** Configuration, session policy, experiment file and administrator policy are merged, and the
   strictest value wins. The administrator policy is the file named by `SPARKCHAOS_ADMIN_POLICY`; if that file is missing
   or invalid, nothing runs.
6. **Observed impact is compared with the plan** several times per second. Exceeding it aborts the experiment.
7. **Everything ends.** Faults expire, experiments time out, and helper processes stop on their own at a deadline or when
   their parent disappears.
8. **Cleanup is verified.** Each action is journaled before the change and checked after it is undone. A cleanup that
   cannot be verified leaves the experiment in `cleanup_required`, and the store accepts no new experiment until it is
   finished or a person confirms it with a note.

There is no switch that disables all checks.

## Default limits

| Setting | Default |
|---|---|
| `max_duration_seconds` (fault) | 300 |
| `max_experiment_seconds` | 1800 |
| `max_affected_partitions` | 4 |
| `max_affected_record_fraction` | 1.0, of a derived copy |
| `max_affected_executors`, `max_affected_processes` | 1 |
| `max_affected_services` | 2 |
| `max_cpu_workers` | 2 |
| `max_memory_mb` | 256 |
| `max_temporary_storage_mb` | 1024 |
| `max_concurrent_faults` | 1 |
| `max_dataset_rows` (load ramp) | 10,000,000 |

## What the package cannot protect

- **Your workload runs for real, at least three times**: two baselines and the fault run, plus restarts. If it writes to a
  table, sends mail or charges cards, it does so each time. Point it at disposable targets, and wrap external effects in
  `ctx.call` with test doubles.
- **An abort is cooperative.** It cancels Spark jobs and stops at the next `ctx` call. Python code that never calls `ctx` and
  runs no Spark job continues until it returns.
- **A shared machine feels CPU, memory and disk pressure.** Limits cap it but do not isolate it.
- **Killing an executor also removes the cached data and shuffle files of other work in the same Spark session.**
- The environment name is what you say it is. Set `production: true` in the configuration of real environments.

## Stopping

- `Ctrl+C` in the controlling process, `chaos.abort()` from another thread, or `sparkchaos experiments abort ID` from another
  terminal. All of them withdraw the fault and clean up.
- After a crash or power loss, run `sparkchaos experiments cleanup`. It is safe to repeat.
- If an action needs a person, check it and run `sparkchaos experiments cleanup ID --resolved "what you checked"`.

How these guarantees are tested is described in the
[safety validation report](https://wisen-it-solutions-pvt-ltd.github.io/wisen-sparkchaos/reports/safety-validation/).
