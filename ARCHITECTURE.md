# Architecture

```text
Experiment + SafetyPolicy ──> Plan (targets, impact, checks, fingerprint) ──> Approval
                                                                                │
      ┌───────────────────────────── Execution ─────────────────────────────────▼──┐
      │ baseline runs ─> fault run ─> restarts ─> compare ─> hypotheses ─> cleanup  │
      │      │              │                                                 │     │
      │  ChaosContext   FaultRuntime <── Watchdog (limits, abort, impact)  journal  │
      └──────┼──────────────┼─────────────────────────────────────────────────┼────┘
         workload      Fault objects, worker ledger                      Store (SQLite)
                                                                              │
                              ExperimentResult ──> rules, score, risks, reports, comparison
```

| Module | Responsibility |
|---|---|
| `experiment`, `hypotheses`, `safety` | definitions, plans, approvals, policy evaluation; no Spark |
| `engine` | the lifecycle of one experiment |
| `runtime` | fault window, events, journal, watchdog, the context given to workloads |
| `faults/`, `streaming`, `driver` | fault types |
| `_worker`, `_pressure` | code that runs in Spark workers and helper processes; standard library only |
| `sparkio` | job groups, metrics, output snapshots |
| `consistency`, `retry`, `recovery` | evaluation of outputs, calls and objectives |
| `rules`, `scoring`, `comparison`, `propagation` | statements about finished results |
| `store` | history, plans, cleanup journal, audit trail |
| `chaos` | the `SparkChaos` facade |
| `cli`, `pytest_plugin`, `dashboard`, `reporting`, `ai`, `observability`, `plugins` | interfaces |

## How it works

- **Worker events.** Spark accumulators lose updates of failed tasks. Workers therefore write one small JSON file per event to the run directory, which the
  driver reads. This needs a shared file system and makes activation provable.
- **Attempt numbers.** Transient faults look at `TaskContext.attemptNumber()`, so the same attempt always behaves the same way.
- **Output snapshots.** Outputs are stored before they are compared, so that a comparison never recomputes a workload while a fault is active.
- **Journal.** An action is saved before its change and marked as verified only after a check.
- **One writer.** SQLite transactions make sure that a store runs one experiment at a time.

Decisions with their reasons are recorded in the
[ADRs](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/tree/main/docs/adr).
