# ADR 3: Worker events through files

**Decision.** Tasks write one JSON file per event to the run directory.

**Alternatives.** Accumulators drop updates of failed attempts. A socket server would open a port on the driver. Spark listeners see failures but cannot tell
injected ones from others.

**Consequence.** Works on `local` and `local-cluster`, and on clusters only with a shared directory. Otherwise results are inconclusive.
