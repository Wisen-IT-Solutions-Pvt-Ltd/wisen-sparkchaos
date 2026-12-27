# Questions and problems

**The verdict is inconclusive although everything looks fine.**
Look at the findings. `EXP001` means that the fault never acted, usually because of a name that differs from the one in `ctx.source` or `ctx.call`,
or a partition that does not exist. `EXP004` names the values that are missing.

**One task failure ends my job at once.**
The session was created with `local[N]`. Use `local[N,4]`.

**"two baseline runs already differ".**
The workload is not deterministic. Look for `current_timestamp`, `rand()` without a seed, `collect_list` or a limit without an order. Ignore such columns
with `ComparePolicy(ignore_columns=("loaded_at",))`.

**New experiments are refused because of an open cleanup.**
Run `sparkchaos experiments cleanup`. If it cannot finish on its own, it says what to check.

**Can I use my existing job without changes?**
Yes, if it returns a DataFrame: task faults then act on the output. For everything else a fault needs a name to act on. Outside of an experiment you can
keep the job independent of this package by passing the loaders and clients as arguments.

**Does it slow my tests down?**
An experiment runs the workload at least three times. See the [overhead report](reports/overhead.md).

**`winutils.exe` is missing on Windows.**
Spark cannot write files without it. For tests, build the shim described in the contributing guide.

**Can I run it in production?**
No. Environments marked or named as production are refused.
