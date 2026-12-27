# Tasks, executors and UDFs

```python
TaskFailure(dataset="orders", partitions=(0, 1), max_failures=2)        # two attempts fail, the third succeeds
TaskFailure(dataset="orders", failure_mode="persistent")                 # a poisoned partition
TaskFailure(dataset="orders", failure_mode="intermittent", probability=0.3)
TaskFailure(dataset="orders", kind="worker_crash")                       # the Python worker process exits
TaskFailure(dataset="orders", kind="delay", delay_seconds=5)             # a straggler
```

`ctx.tasks(df, "orders")` adds a pass-through step to the DataFrame. Rows and schema stay the same. The step costs time.
Baselines and restarts contain the same step without the fault, so run times stay comparable.

**Every Spark action counts.** An action computes the DataFrame again and meets the fault again. If one injected failure shows up
several times, rule `TSK004` says so. Cache the DataFrame, or give the fault only to the part you care about.

## Executor loss

```python
ExecutorLoss(dataset="orders")                       # simulation: the attempts on one partition fail
ExecutorLoss(mode="infrastructure")                  # really kills an executor of a local-cluster session
```

The simulation shows how tasks are repeated. It does not lose shuffle files or cached blocks. For that, use a `local-cluster[2,1,1024]`
session, set `allow_infrastructure_faults`, and approve with `confirm_environment`. At least one executor always survives. The
[fidelity report](../reports/fidelity.md) compares both.

## UDFs

```python
from pyspark.sql.functions import udf

def job(ctx):
    score = udf(ctx.udf("score", compute_score), "double")
    ...

UdfFault(udf="score", kind="exception")        # or worker_crash, null_result, wrong_type, serialization, delay
```

`null_result` and `wrong_type` are the interesting ones: the job completes, and only an output check notices.
