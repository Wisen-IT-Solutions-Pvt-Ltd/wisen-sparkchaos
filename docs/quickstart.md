# Quick start

This example needs no Spark. A job reads exchange rates from a service, and the service is down for a moment.

```python
--8<-- "examples/01_first_experiment.py"
```

`plan.preview()` shows the target, the largest planned impact and the safety checks. `chaos.approve(plan)` allows this plan to run
once. `result.summary()` prints the verdict with every hypothesis, the recovery time, the findings and the cleanup state.

Shorter, when you do not need to look at the plan first:

```python
result = chaos.run(experiment, approved=True)
```

## With Spark

```python
--8<-- "examples/20_task_failure.py"
```

The first experiment passes because Spark repeats the failed attempt. In the second one the same partition fails every time. The
expected result is a loud failure, which `fails_with` states.

`_common.py` in the examples folder only creates the session and a temporary history.

## Without writing Python

```bash
sparkchaos init
sparkchaos campaigns run chaos/campaign.yaml --workloads chaos_workloads --approve
```

`init` writes a workload module, one experiment as YAML, and a campaign. Existing files are never overwritten.

Next: [concepts](concepts.md), or a guide for [data faults](guides/data.md), [services](guides/services.md) or
[streaming](guides/streaming.md).
