# Contributing

Bug reports, new scenarios, better rules and documentation fixes are welcome. Report security problems by email as described
in [SECURITY.md](SECURITY.md).

## Setup

```bash
git clone https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos
cd wisen-sparkchaos
python -m venv .venv && . .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev,spark]"
pre-commit install
```

Spark tests need Java 17 or 21. They are skipped without it; set `SPARKCHAOS_REQUIRE_SPARK=1` to turn that into a failure, as
CI does.

### Spark on Windows without winutils.exe

```bash
sh tools/winfs/build.sh      # needs a JDK; writes tools/winfs/nopermfs.jar
export SPARKCHAOS_TEST_SPARK_CONF='{"spark.driver.extraClassPath": "<repo>/tools/winfs/nopermfs.jar",
  "spark.executor.extraClassPath": "<repo>/tools/winfs/nopermfs.jar",
  "spark.hadoop.fs.file.impl": "wso.testing.NoPermissionLocalFileSystem",
  "spark.hadoop.fs.AbstractFileSystem.file.impl": "wso.testing.NoPermissionLocalFs"}'
```

The shim turns POSIX permission calls into no-ops. Use it for tests only.

## Checks

```bash
ruff check . && ruff format --check .
mypy
pytest                          # unit, safety, security, property and Spark tests
pytest -m examples              # every script in examples/
pytest -m infrastructure        # kills a real executor; run it alone, it needs about a minute
pytest -m performance
python tools/gen_docs.py --check
mkdocs build --strict
```

Add `-n 3` (pytest-xdist) to the Spark tests to run them in parallel.

## Rules for changes

- **Missing evidence is never a pass.** A value that was not measured is `None` with a note that says why.
- **Journal before acting.** Anything a fault changes outside the Python process gets a cleanup action first, and a test in
  `tests/safety` that removes it after a simulated crash.
- A new fault type declares its category, mechanism, fidelity, side effects, cleanup and limitations, and appears in at least
  one scenario. A test enforces the last part.
- A new rule has a test that triggers it and one that comes close without triggering it.
- Do not add options that skip safety checks.
- Run `python tools/gen_docs.py` after changing faults, scenarios, rules, settings or commands.

By contributing you agree that your contribution is licensed under the Apache License 2.0.
