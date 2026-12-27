# wisen-sparkchaos

**Break your PySpark pipeline on purpose, in a safe place, and find out whether it recovers with the right data.**

You state what must stay true, pick a fault, and get a controlled experiment: baseline runs, one run with the fault,
recovery, output comparison and verified cleanup. The verdict is **passed**, **failed** or **inconclusive**. When the fault
never acted or a value could not be measured, the verdict is inconclusive, never a pass.

- **New here?** [Install](installation.md) it and follow the [quick start](quickstart.md), then read the
  [concepts](concepts.md).
- **Looking for an experiment?** Browse the [scenario catalog](reference/scenarios.md).
- **Setting it up for a team?** Read about [safety](project/safety.md) and [CI](guides/ci.md) first.
- **Deciding whether it fits?** See the [limitations](project/limitations.md) and the
  [implementation status](project/status.md).

## Principles

- **Missing evidence is not success.** Every number has a source, or a note that says why it is missing.
- **Small and reversible.** Faults act on derived data and instrumented calls. Faults on real resources are off by default.
- **Plan, approve, run once.** What you approve is exactly what runs.
- **Clean up or say so.** Cleanup is journaled and verified, and unfinished cleanup blocks new experiments.

## Who uses it

Wisen IT Solutions uses this package for resilience exercises in the
[PySpark Course](https://pythontrainingcourses.com/data-engineering/pyspark-training/ "PySpark Course") and the
[Data Engineering Course](https://pythontrainingcourses.com/data-engineering-training/ "Data Engineering Course"):
participants predict how their pipeline reacts to a failure, then run the experiment and compare. More courses are on the
[homepage](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions").
