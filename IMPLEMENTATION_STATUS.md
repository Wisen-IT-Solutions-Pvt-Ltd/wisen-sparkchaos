# Implementation status

Version 0.1.0, 27 December 2026. "Tested" means that automated tests ran and passed on the maintainers' machine. The GitHub Actions workflows first ran on
27 December 2026: Spark 4.0, Spark 3.5, the examples and Windows passed; one path test failed on Linux and macOS and was fixed afterwards.

## Working and tested

| Area | Tested with |
|---|---|
| Lifecycle, plans, approvals, safety policy, watchdog, abort, timeouts | unit and safety tests |
| Cleanup journal, crash recovery, manual resolution | safety tests, one per action type |
| Task, worker crash, UDF, executor simulation | PySpark `local[2,4]` |
| Real executor kill and replacement | PySpark `local-cluster[2,1,1024]` |
| Corruption, skew, schema drift, views, SQL settings | PySpark `local[2,4]` |
| Service, storage, dependency, interruption, checkpoint faults | unit tests; Parquet checkpoints with PySpark |
| Structured Streaming: restart, sink failure, checkpoint loss, late, duplicate and malformed events | PySpark with JSON files |
| Driver kill, CPU, memory and disk load, TCP proxy | real processes and sockets on Windows |
| Output comparison, retry analysis, hypotheses, rules, score, risks, comparison, RTO and RPO | unit, property and Spark tests |
| Load ramp, tolerance search, idempotency check | unit and Spark tests |
| Reports, history, export and import, CLI, dashboard API, pytest plugin, plugins | unit tests |
| 24 example scripts and one pytest example | run by a test |

## Written but only partly validated

| Item | What is missing |
|---|---|
| `ToxiproxyController` | tested against a stub of the HTTP interface, not a server |
| Anthropic and OpenAI providers | tested with stub clients, not with the services |
| Dashboard pages | the API is tested; the overview page was looked at once in a browser and has no automated test |
| 71 scenario templates | all are built and planned by tests; the underlying fault types are executed, but not every template on its own |
| CI templates for GitLab, Jenkins and Azure | syntax checked, never run |
| Release workflow | never run |
| PySpark 3.5 | on GitHub Actions (Linux, Java 17) the Spark tests passed, with PyArrow and executor kill. On Windows with Java 21 they passed with 3.5.10 without PyArrow; the Arrow path needs Java 17. Some runs of `tests/integration/test_data.py` hung until their time limit; the same tests then passed in repeated runs and the cause is unknown |

## Not implemented

- Adapters for Kubernetes, YARN, Docker, AWS, Azure, Google Cloud and Kafka; a JVM extension; Spark Connect.
- OpenTelemetry, PDF reports.
- The long-term targets of 100 scenarios (now 71), 150 rules (now 42) and 50 examples (now 25).

[ROADMAP.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/ROADMAP.md) has the order in which these may follow, and
[LIMITATIONS.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/LIMITATIONS.md) the consequences.

## Last test run

27 December 2026, Windows 11, Python 3.12.13, PySpark 4.0.5, Java 21:

| Suite | Result |
|---|---|
| Unit, safety, security and property tests | 267 passed |
| Spark integration tests | 66 passed |
| Real executor kill on `local-cluster` | 2 passed |
| Examples | 25 passed |
| Performance budgets | 2 passed |
| Coverage, lines and branches | 92% in total; `safety` 99%, `store` 97%, `engine` 96%, `runtime` and `chaos` 94% |
| Ruff, mypy (strict), Bandit (medium and high) | no findings |

Coverage does not see code that runs in Spark workers (`_worker`) or in the pytest plugin's separate process. Both are checked through their effects. The target of
full branch coverage for safety and cleanup code has not quite been reached.

The unit, safety, security and property tests also ran on Python 3.10, 3.11 and 3.13.

## Publication

The package has not been published to PyPI, and no repository has been created. On 26 December 2026 the name `wisen-sparkchaos` was free on PyPI. Both steps need the
owner's decision. The release workflow uses Trusted Publishing, so no token has to be stored.
