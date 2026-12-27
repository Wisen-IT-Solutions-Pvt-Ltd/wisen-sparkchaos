# Installation

```bash
pip install "wisen-sparkchaos[spark,arrow]"
```

Python 3.10 or later. PySpark needs Java; Spark 4.0 runs on Java 17 or 21. PySpark is an extra because clusters bring their own
copy, which a second one from pip must not hide.

| Extra | Adds |
|---|---|
| `spark` | PySpark |
| `arrow` | pandas and PyArrow, which task faults use to pass rows through unchanged |
| `pressure` | psutil, for memory pressure and driver kill |
| `dashboard` | the local web dashboard |
| `observability` | Prometheus metrics |
| `ai` | the optional assistant |
| `all` | everything above except PySpark |

Check the result with `sparkchaos doctor`.

## Test session

Create it with a retry limit:

```python
spark = SparkSession.builder.master("local[2,4]").getOrCreate()
```

`local[2]` allows a single attempt per task, so a job fails on the first task error, unlike on a cluster. The second number is the
number of attempts.
