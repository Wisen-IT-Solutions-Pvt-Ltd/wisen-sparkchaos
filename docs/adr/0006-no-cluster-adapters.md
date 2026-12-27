# ADR 6: No adapters for clusters and clouds in the first version

**Decision.** Real executor faults are limited to `local-cluster`, where the session owns every process.

**Why.** Code that kills pods or containers must be tested against real clusters, including its permission checks. That was not possible for this version, and an
untested adapter would be a risk rather than a feature.

**Consequence.** The roadmap lists adapters. The package has no extras for them that would suggest otherwise.
