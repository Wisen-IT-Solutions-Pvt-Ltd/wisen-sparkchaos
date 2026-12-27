# ADR 4: Approval is bound to a fingerprint

**Decision.** A plan has a hash over the definition, the workload's code, the effective policy, the limits and the environment. An approval covers this hash,
expires and is consumed by the first execution. Checks run again at the start.

**Why.** "Approved" must refer to something precise, also when planning and running happen in different processes.

**Consequence.** Any change to the workload needs a new plan. Lambdas and closures are identified by their code and captured values where these can be read.
