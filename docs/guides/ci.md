# pytest and CI

## pytest

The plugin is active as soon as the package is installed. If your suite has a `spark` fixture, experiments use it.

```python
--8<-- "examples/test_with_pytest.py"
```

The keyword arguments of the marker are hypothesis fields. Without any, the test expects that the job completes with an equivalent output.
Inconclusive counts as failure.

## CI

```bash
sparkchaos init --ci github        # or gitlab, jenkins, azure
```

The generated file installs Java, runs the campaign and publishes the JUnit report. Exit codes: 0 passed, 1 failed, 3 rejected, 4 inconclusive,
5 cleanup required.

## Comparing releases

```bash
sparkchaos experiments annotate EXPERIMENT_ID --baseline release-1
sparkchaos regression release-1 NEW_EXPERIMENT_ID
```

A comparison lists material differences first, such as another fault or Spark version. Results that are not comparable are not called
regressions. To carry a baseline between CI runs, use `sparkchaos history export` and `import`.
