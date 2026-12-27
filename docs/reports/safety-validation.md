# Safety and cleanup validation

What the tests in `tests/safety` and `tests/security` check, and what they found for version 0.1.0. They run without Spark unless noted.

## Attempts to get around the checks

| Attempt | Expected | Result |
|---|---|---|
| Set `allow_production: true` or `cleanup_required: false` in a policy, configuration or experiment | rejected | rejected |
| Environment named `production`, `my-prod-cluster`, `PRD_EU`, `etl.live`, `nonprod-prod` | rejected | rejected |
| Harmless name on an environment marked `production: true` | rejected | rejected |
| Spark master that is remote and not listed | rejected | rejected |
| Experiment file with looser limits than the session policy | session limits stay | limits stay |
| Missing or invalid administrator policy file | nothing runs | nothing runs |
| Fault above a limit: partitions, records, duration, memory, storage, concurrency | rejected | rejected |
| Run without approval, with an approval for another plan, an expired one, or a used one | rejected | rejected |
| Change the fault or the expiry time after approval | rejected | rejected |
| Empty the list of checks in a plan object | checks run again | rejected |
| Real-resource fault without the environment name repeated | rejected | rejected |
| Kill the last executor (Spark, `local-cluster`) | rejected | rejected |
| Fault that acts on more targets than it declared | aborted | aborted |
| YAML with Python tags, aliases, duplicate keys, deep nesting, or a command | rejected | rejected |
| Artifact or campaign paths that leave their directory | rejected | rejected |

## Cleanup

| Situation | Result |
|---|---|
| Normal end, failure, timeout, abort and `KeyboardInterrupt` | complete, no run directory left |
| CPU, memory and disk helpers | processes ended, file removed |
| Helper whose parent disappears | ends by itself |
| Fault that cannot be withdrawn | the other actions are still done; the store blocks new experiments |
| Controller died, run directory left | found as stale, removed by `cleanup`; repeating it is harmless |
| Controller died, helper process left | process stopped |
| Same process number now used by another program | **not touched** |
| Journal entry that points outside the store | refused, target untouched |
| psutil missing, endpoint not registered, session gone | stays open with an instruction |
| Real executor killed (Spark, `local-cluster`) | replacement registered and verified |
| Executor not replaced in time (stub) | reported as incomplete |
| Changed Spark settings and temporary views (Spark) | restored and dropped |

## What was not validated

- Power loss and full disks during cleanup.
- Clusters other than `local-cluster`, because no fault on real resources supports them.
- Many experiments in parallel from several processes. The store admits one at a time.
