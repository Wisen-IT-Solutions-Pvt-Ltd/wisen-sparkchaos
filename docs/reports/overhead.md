# Overhead

What the framework itself costs. Measured on 27 December 2026 with `python benchmarks/bench_overhead.py --spark` on one laptop with
Windows 11, 16 logical CPUs, Python 3.12.13, PySpark 4.0.5 in `local[2,4]` and Java 21. The raw numbers are in
[`benchmarks/results/overhead.json`](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkchaos/blob/main/benchmarks/results/overhead.json).

| Operation | Median | Minimum | Maximum | Runs |
|---|---|---|---|---|
| Plan with safety checks, no Spark | 10 ms | 9 ms | 26 ms | 15 |
| Complete experiment with an empty workload, no Spark | 214 ms | 198 ms | 312 ms | 15 |
| Render the HTML report of one experiment | 29 ms | 27 ms | 30 ms | 15 |
| Render the JSON report | 1.2 ms | 1.1 ms | 1.3 ms | 15 |
| A small Spark aggregation alone, 100,000 rows | 168 ms | 157 ms | 215 ms | 5 |
| Complete experiment around that aggregation, one failed task | 10.0 s | 9.8 s | 10.2 s | 5 |

## How to read this

- The last two rows are **not** a slowdown factor. An experiment runs the workload three times, stores and compares the outputs, waits for a task retry,
  and sends the rows through Python workers.
- Most of the 10 s goes to Python worker processes, which start slowly on Windows. The two baseline runs use them as well, so that baseline and fault
  run are comparable. Linux has not been measured.
- The cost is mostly fixed. For a job of several minutes, running it three times is what matters.

These numbers describe the cost of testing. They say nothing about the resilience of any workload.
