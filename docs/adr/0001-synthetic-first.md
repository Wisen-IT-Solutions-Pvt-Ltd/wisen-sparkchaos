# ADR 1: Synthetic faults by default

**Decision.** Most faults act on derived DataFrames, task attempts and instrumented calls. Real processes and executors need separate permissions.

**Why.** Developers should be able to run experiments on a laptop and in CI. Synthetic faults are repeatable and leave nothing behind.

**Consequence.** Each fault type has to state its fidelity, and results carry it. A simulated executor loss is labelled as synthetic everywhere.
