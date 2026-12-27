# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow semantic versioning.

## 0.1.0 (unreleased)

First version.

- Experiment lifecycle: plan, safety checks, approval, baseline runs, fault, recovery, validation, verified cleanup.
- 17 fault types and 71 scenario templates.
- Hypotheses, exact, keyed and fingerprint output comparison, retry and side-effect analysis, 42 diagnostic rules.
- Structured Streaming experiments with restart, sink and checkpoint faults.
- Opt-in faults on real resources: executor kill on `local-cluster`, driver process kill, CPU, memory and disk load,
  TCP proxy.
- Campaigns, resilience score, risk register, regression comparison, RTO and RPO evaluation.
- `find_tolerance`, `check_idempotent` and `load_ramp`.
- Reports in seven formats, SQLite history with export and import, command line, pytest plugin, CI templates, dashboard,
  Prometheus metrics, webhook summary, plugins and an optional AI assistant.
