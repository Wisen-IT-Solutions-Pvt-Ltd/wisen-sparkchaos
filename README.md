# wisen-sparkchaos

**Break your PySpark pipeline on purpose, in a safe place, and find out whether it recovers with the right data.**

wisen-sparkchaos is a chaos engineering toolkit for Apache PySpark. You state what must stay true ("the job
completes and the output is the same"), pick a fault (a failing task, a skewed key, a dead service, a lost
checkpoint, a killed driver), and it runs a controlled experiment: baseline runs, one run with the fault,
recovery, output comparison and verified cleanup. The result says **passed**, **failed** or **inconclusive**, and
lists the evidence. If the fault never took effect or something could not be measured, the answer is
*inconclusive*, never a pass.

Faults are synthetic and stay inside your test workload by default. Anything that touches real processes or
executors is switched off until you allow it, and production environments are always refused.

[Documentation](https://wisen-it-solutions-pvt-ltd.github.io/wisen-sparkchaos/) ·
[Source code](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos) ·
[Changelog](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/CHANGELOG.md) ·
[Homepage](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions")

```bash
pip install "wisen-sparkchaos[spark,arrow]"   # with PySpark
pip install wisen-sparkchaos                  # planning, reports, and workloads without Spark
```

## Quick start

```python
from pyspark.sql import SparkSession
from wisen_sparkchaos import Experiment, SparkChaos, SteadyState, TaskFailure

spark = SparkSession.builder.master("local[2,4]").getOrCreate()   # 2 cores, 4 attempts per task


def store_totals(ctx):
    orders = ctx.spark.range(1000).selectExpr("id % 5 AS store", "id AS amount")
    return ctx.tasks(orders, "orders").groupBy("store").sum("amount")


chaos = SparkChaos(spark, environment="local-test")
result = chaos.run(
    Experiment(
        "one-task-fails",
        store_totals,
        TaskFailure(dataset="orders"),
        SteadyState(job_completes=True, output_equivalent=True, max_task_retries=2),
    ),
    approved=True,
)
result.summary()
result.assert_hypotheses_passed()
result.export("resilience.html")
```

Use `local[2,4]`, not `local[2]`: plain local mode allows one attempt per task, so no retry can ever be observed.
A diagnostic rule tells you when that happens.

The names passed to `ctx` are where faults can act. Without a fault these methods do nothing special, so the
same function can serve as your job:

| In the workload | Faults that can act there |
|---|---|
| `ctx.source("orders", df)` | corrupt, missing or duplicate records, skewed keys, schema drift |
| `ctx.tasks(df, "orders")` | task failures, worker crashes, stragglers, simulated executor loss |
| `ctx.udf("score", fn)` | exceptions, wrong or missing results in a Python UDF |
| `ctx.view("prices", df)` | missing or empty upstream view |
| `ctx.call("payments", fn)` | outages, timeouts, rate limits, lost responses, storage errors |
| `ctx.boundary("after-load")` | driver interruption, checkpoint damage, memory errors |
| `ctx.checkpoint("clean", build)` | reuse, loss and truncation of saved results |

### As a pytest test

```python
import pytest
from wisen_sparkchaos import RetryPolicy, ServiceFault


@pytest.mark.chaos(ServiceFault(target="orders-api", mode="timeout", failures=2), job_completes=True, max_call_attempts=3)
def test_orders_survive_a_timeout(ctx):
    return RetryPolicy(max_attempts=3).run(lambda: ctx.call("orders-api", fetch_orders))
```

### From the command line

```bash
sparkchaos init --ci github                       # a small working project and a CI workflow
sparkchaos campaigns run chaos/campaign.yaml --workloads chaos_workloads --approve --report chaos.xml
sparkchaos regression release-1 release-2         # exit code 1 when resilience got worse
sparkchaos scenarios list                         # 71 ready-made experiment templates
```

## What it does

- **17 fault types** in four groups: task and executor, data and schema, services and storage, resources and
  processes. Each one documents how it works, how close it is to the real failure, and what it leaves behind.
- **Hypotheses** about completion, recovery time, output, duplicates, retries and runtime, plus your own checks.
- **Output comparison** by exact rows, by key with a tolerance, or by fingerprint. Two baseline runs first show
  whether the job is deterministic at all.
- **Hidden problems.** It finds duplicate side effects after a lost response, retries without a pause, permanent
  errors that are retried, checkpoints that are trusted although damaged, and bad input that passes silently.
  42 diagnostic rules explain each finding and what to do.
- **Structured Streaming**: query restart, sink failure after a write, checkpoint loss, duplicate, malformed and
  late events, with idempotent and appending sinks.
- **Real faults, if you allow them**: executor kill and replacement on `local-cluster`, kill of a supervised driver
  process, bounded CPU, memory and disk load, and a TCP proxy that delays, drops or resets connections.
- **Developer helpers**: `find_tolerance` searches for the breaking point, `check_idempotent` runs a write twice,
  `load_ramp` raises the input size, `compare` finds regressions between two releases.
- **Campaigns, scores and risks.** Categories you never tested cost points and are listed by name.
- **Reports** as HTML, JSON, YAML, Markdown, CSV, text and JUnit XML, a local history in SQLite, and an optional
  read-mostly web dashboard.
- **Extensible** with your own faults, rules and workloads. An AI assistant that explains results is optional, off by
  default, and can never run anything.

## Safety

- A plan shows targets, the largest possible impact and every safety check before anything runs. Approval covers one
  exact plan, once, for a limited time. Changing the workload or a limit invalidates it.
- Environments that look like production are refused, and there is no switch to override that. Remote Spark masters
  must be on an allowlist.
- Experiment files can lower limits but never raise them. An administrator policy can tighten them for everyone.
- Impact is watched while the fault is active. Exceeding the plan, a timeout or an abort request stops the run.
- Every change is written to a journal before it is made and verified after it is undone. If the controller crashes,
  `sparkchaos experiments cleanup` finishes the job, and new experiments wait until it has.
- Experiment files are data: they name registered workloads and cannot contain code.

Read [SAFETY.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/SAFETY.md) before you enable
environment or infrastructure faults.

## Limitations

- Tested on Windows with PySpark 4.0.5, Python 3.12 and Java 21, in `local` and `local-cluster` mode. PySpark 3.5 was
  tested without PyArrow only, because its Arrow version needs Java 17. PySpark 3.4, Linux and macOS are untested so far.
- Synthetic faults reproduce the visible effect of a failure, not every side effect. A simulated executor loss fails
  task attempts; it does not lose shuffle files or cached blocks.
- There are no adapters for Kubernetes, YARN, Docker, cloud services or Kafka brokers, and Spark Connect sessions are
  not supported.
- A score summarizes what you tested. It is not a probability of failure, and a pass on a laptop does not certify a
  production cluster.

The full list is in [LIMITATIONS.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/LIMITATIONS.md), and
[IMPLEMENTATION_STATUS.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/IMPLEMENTATION_STATUS.md) says
what is tested, untested and planned.

## Who uses it

Wisen IT Solutions built this package for the resilience exercises in our
[PySpark Course](https://pythontrainingcourses.com/data-engineering/pyspark-training/ "PySpark Course") and
[Data Engineering Course](https://pythontrainingcourses.com/data-engineering-training/ "Data Engineering Course").
Participants write a pipeline that works, predict what happens when a task dies or a payment service loses a
response, and then run the experiment. The prediction is often wrong, and that is the lesson: retries are easy to
add and hard to get right.

## Development

```bash
git clone https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos
cd wisen-sparkchaos
pip install -e ".[dev,spark]"
ruff check . && ruff format --check . && mypy
pytest                      # Spark tests are skipped without Java
pytest -m examples          # run every script in examples/
pytest -m infrastructure    # kills a real executor of a local-cluster session
```

See [CONTRIBUTING.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/CONTRIBUTING.md).

## Support

Report bugs and ideas on [GitHub](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/issues). For other
questions, email [info@wisenitsolutions.com](mailto:info@wisenitsolutions.com).

## Authors and license

Kannan Wisen (Kannan Subash) and Gym Prathap,
[Wisen IT Solutions](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions"), Chennai, India.

Released under the Apache License 2.0. See the `LICENSE` and `NOTICE` files.
