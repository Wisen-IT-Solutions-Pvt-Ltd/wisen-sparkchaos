# Services, storage and retries

```python
ServiceFault(target="payments", mode="timeout", failures=2)
StorageFault(target="report-store", mode="disk_full")
DependencyFault(target="xgboost")          # for ctx.require("xgboost")
```

`failures` is the number of matching calls that fail; `skip_calls` lets some succeed first. The errors are real Python exceptions:
`ConnectionError`, `TimeoutError`, `PermissionError`, `OSError` with the right `errno`. HTTP-like errors carry `status_code`. If your client
raises its own type, register it:

```python
register_exception("driver-error", MyDriverError)
ServiceFault(target="db", raises="driver-error")
```

## The lost response

With `response_lost` the call succeeds and then its answer is lost. The client cannot tell this from a failure, so it tries again:

```python
--8<-- "examples/03_lost_response.py"
```

## What the retry analysis reports

Attempts per call, the pauses between them, and whether they grow. Rules point out calls that are never retried (`RTY001`), permanent errors
that are (`RTY002`), retries without a pause (`RTY003`) and exhausted retries (`RTY005`). `RetryPolicy` is a small helper with exponential
backoff and jitter. You do not have to use it; any retry library works.

## The breaking point

```python
--8<-- "examples/05_breaking_point.py"
```

## Real connections

`ChaosProxy` forwards a local port to a local service and can add latency, limit bandwidth, reset, refuse or swallow connections. Your job
connects to the proxy. See `examples/09_network_faults.py`. Upstreams other than the local machine must be named in `allowed_hosts`.
