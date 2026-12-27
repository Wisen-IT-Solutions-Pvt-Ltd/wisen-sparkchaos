# YAML definitions and campaigns

```yaml
experiment:
  name: price-api-outage
workload:
  reference: orders_total        # registered with @register_workload("orders_total")
hypothesis:
  job_completes: true
  output_equivalent: true
fault:
  type: service
  target: price-api
  mode: unavailable
safety:
  max_affected_services: 1       # can only be stricter than the session policy
```

A file cannot contain code: it names a workload that a trusted Python module has registered. Unknown keys, YAML aliases, duplicate keys and
custom tags are rejected.

```yaml
campaign:
  name: nightly
  stop_on_critical_failure: true
  experiments: [price-api-outage.yaml, skew.yaml]
```

```bash
sparkchaos experiments validate chaos/price-api-outage.yaml
sparkchaos experiments plan chaos/price-api-outage.yaml -w chaos_workloads       # prints the plan identifier
sparkchaos experiments run PLAN_ID -w chaos_workloads --approve
```

`plan` and `run` can happen at different times or by different people. If the workload, a limit or the environment changed in between, `run`
refuses.

## Configuration

```yaml
environment: {name: local-test}
store: .sparkchaos
safety: {max_affected_partitions: 2}
recovery: {rto_seconds: 120}
profiles:
  ci:
    safety: {max_experiment_seconds: 300}
```

`sparkchaos.yaml` or `sparkchaos.toml` in the working directory is read automatically. See the [settings](../reference/settings.md).
