# Compatibility

| | Declared | Tested locally for 0.1.0 | In the CI matrix (not run yet) |
|---|---|---|---|
| Python | 3.10 to 3.13 | see the table below | 3.10, 3.11, 3.12, 3.13 |
| PySpark | 3.4 or later | 4.0.5; 3.5.10 without Arrow | 4.0, 3.5 (allowed to fail) |
| Java | what your Spark version supports | 21 | 17, 21 |
| Operating system | any | Windows 11 | Linux, Windows, macOS |

Local results by Python version on Windows 11:

| Python | Unit, safety, security and property tests | Spark tests |
|---|---|---|
| 3.12 | passed | passed with PySpark 4.0.5 |
| 3.11 | passed | passed with PySpark 3.5.10 and Java 21, except the Arrow path (see below) |
| 3.10, 3.13 | passed | not run |

**Spark 3.5 needs Java 17 for Arrow.** Its Arrow version does not work with Java 21, so any `mapInArrow` or Pandas UDF fails there, with or without this
package. Task faults use `mapInArrow` when PyArrow is installed. Use Java 17, or leave out the `arrow` extra.

## Spark session types

| Session | Synthetic and application faults | Real executor kill |
|---|---|---|
| `local[N,M]` | yes; M is the number of task attempts | no |
| `local[N]` | yes, but Spark never retries a task | no |
| `local-cluster[...]` | yes | yes |
| standalone, YARN, Kubernetes | untested; needs `allowed_masters` and a shared history directory | refused |
| Spark Connect | no | no |

## Optional dependencies

| Extra | Packages | Without it |
|---|---|---|
| `spark` | pyspark | workloads that do not use Spark still work |
| `arrow` | pandas, pyarrow | task faults pass rows through Python objects instead of Arrow batches; slower |
| `pressure` | psutil | memory pressure and driver kill are refused |
| `dashboard` | fastapi, uvicorn | no dashboard |
| `observability` | prometheus-client | no Prometheus metrics; the webhook still works |
| `ai` | anthropic, openai | no assistant |

`all` installs everything except PySpark, because clusters ship their own copy.

On Windows, Spark needs `winutils.exe` to write Parquet files. The repository contains a test-only replacement; see
[CONTRIBUTING.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/CONTRIBUTING.md).
