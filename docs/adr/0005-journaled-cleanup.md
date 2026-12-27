# ADR 5: Journal before acting, block until clean

**Decision.** Cleanup actions are stored before a change is made. A store with unfinished cleanup accepts no new experiment.

**Why.** Controllers crash. Leftovers of one experiment would also distort the next one.

**Consequence.** Some actions cannot be verified by a machine. A person then confirms them with a note, which goes to the audit trail.
