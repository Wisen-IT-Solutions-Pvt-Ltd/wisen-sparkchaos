# Results, reports and the dashboard

```python
result.verdict, result.phase
result.metric("failed_tasks")          # None when it was not measured
result.findings                        # rule, message, impact, what to do
result.consistency                     # rows that are missing, duplicated or changed
result.evidence                        # what every statement rests on
result.propagation()                   # networkx graph from fault to output
result.export("report.html")           # .json .yaml .md .csv .txt .xml
```

HTML reports are single files without scripts. Secrets are masked by name and shape before anything is stored, but treat reports from sensitive
jobs as confidential.

## History

```python
chaos.store.history(tag="ci", verdict="failed")
chaos.compare("release-1", result.id)
chaos.resilience_score()
chaos.risks()
```

`compare` ignores a change in `runtime_increase` when the time lost to the fault differs by less than one second. Jobs that take milliseconds
show large ratios by chance.

## The score

--8<-- "docs/_score.md"

## Dashboard

`sparkchaos dashboard` starts a local page with results, evidence, the catalog and a definition checker. It can ask a running experiment to stop.
It cannot start one. It listens on 127.0.0.1; other addresses need `--allow-remote`, and then every request needs the token that is printed at
the start.

## Metrics and notifications

```python
from wisen_sparkchaos.observability import PrometheusMetrics, notify
metrics = PrometheusMetrics(); metrics.attach(chaos); metrics.observe(result); print(metrics.text())
notify("https://hooks.example.com/...", result)     # a short summary without error texts or evidence
```

Nothing is sent unless you call `notify`.
