# Concepts

## One experiment

1. **Plan.** Targets, planned impact and safety checks are computed. Nothing starts.
2. **Approval** for this plan.
3. **Baseline.** The workload runs twice without a fault. If the outputs differ, it is not deterministic, and output comparison
   cannot prove anything.
4. **Fault run.** The workload runs once with the fault. A watchdog checks the time limit, abort requests and the observed impact.
5. **Recovery.** If the run failed and restarts are configured, the workload starts again in the same artifact directory. By
   default the fault is withdrawn first.
6. **Validation.** The output is compared with the baseline and every hypothesis is evaluated.
7. **Cleanup**, with a check for each action.

## Phase and verdict

They answer different questions. The *phase* says whether the procedure ended properly: `completed`, `failed`, `aborted` or
`cleanup_required`. The *verdict* says what it showed:

| Verdict | Meaning |
|---|---|
| passed | the fault acted and every hypothesis was measured and holds |
| failed | at least one hypothesis was measured and does not hold |
| inconclusive | the fault did not act, a value is missing, or the experiment was aborted |

An experiment can be *completed* and *failed*: it worked, and it found a weakness.

## The context

The workload is a function with one argument. A parameter named `ctx` or anything else receives the context, a parameter named
`spark` receives the session. It may return a DataFrame, a dictionary of DataFrames or a plain value.

| Method | Purpose |
|---|---|
| `source(name, df)` | input that data faults can change |
| `tasks(df, name)` | tasks that can fail; without it, faults named `output` act on the returned DataFrame |
| `udf(name, fn)` | a Python function that can fail |
| `view(name, df)` | a temporary view that can be missing or empty |
| `call(target, fn, *args)` | one attempt of a call to something outside |
| `boundary(name)` | a point where the driver can be interrupted |
| `checkpoint(name, build)` | a saved result that a restart reuses if it is complete |
| `side_effect(key)` | reports an effect such as a payment, to find duplicates |
| `metric(name, value)` | your own measurement, available as `custom.<name>` |
| `record_recovery_point(epoch)` | the time of the newest safe data, for RPO |
| `trigger(fault)` | starts a fault with a manual schedule |
| `sleep`, `check_abort`, `random`, `artifacts`, `role`, `seed`, `scale` | helpers |

## Hypotheses

`SteadyState` has fields for the common expectations; the [settings page](reference/settings.md) lists them. Your own checks receive the
output:

```python
SteadyState(job_completes=True, checks={"totals are positive": lambda df: df.where("total <= 0").count() == 0})
```

For any other metric, relative to the baseline if you like:

```python
from wisen_sparkchaos import Hypothesis
SteadyState(extra=(Hypothesis(metric="custom.rows", operator=">=", threshold=0.95, relative_to_baseline=True),))
```

## When a fault acts

A fault is active from the start of the fault run, after `Schedule(after_seconds=...)`, or when the workload calls
`ctx.trigger(name)`. It expires after `duration_seconds`. Starting is asynchronous: a trigger is the earliest moment, not an exact one.

Random choices are seeded. The same seed, data and partitioning select the same rows and task attempts.
