# ADR 2: Missing evidence is inconclusive

**Decision.** A hypothesis passes only when the fault was activated and the value was measured. The verdict has three states.

**Why.** The usual way for a chaos test to be wrong is that nothing happened. A green result would then be harmful.

**Consequence.** Metrics are nullable and carry a note. pytest, JUnit and exit codes treat inconclusive as an error.
