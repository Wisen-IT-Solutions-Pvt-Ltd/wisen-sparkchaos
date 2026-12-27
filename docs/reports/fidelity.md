# Fault fidelity

How close are the faults to the failures they stand for? This page separates what was compared with a real failure from what was not.

## Executor loss: simulated and real

Both modes ran three times in one `local-cluster[2,1,1024]` session (27 December 2026, PySpark 4.0.5, Java 21, Windows 11). The job shuffles and caches
20,000 rows in four partitions and then aggregates them. In the real case an executor is killed after the data was cached. In the simulation, one task attempt
of the output fails.

| | Real kill (3 runs) | Simulation (3 runs) |
|---|---|---|
| Verdict: completes, same output | passed, passed, passed | passed, passed, passed |
| Failed task attempts | 1, 1, 1 | 1, 1, 1 |
| Repeated stages | 1, 1, 1 | **0, 0, 0** |
| Recovery time | 5.1, 5.1, 5.1 s | 3.6, 3.5, 3.1 s |
| Run time with the fault | 7.0, 6.5, 7.1 s | 6.0, 5.5, 5.3 s |
| Fastest baseline | 0.9, 0.6, 0.5 s | 4.3, 5.1, 5.3 s |

In earlier sessions the real kill caused two failed attempts instead of one. It depends on what the executor was doing at that moment.

The baseline of the simulation is slower because it contains the same pass-through step in Python as the fault run. Without that, the cost of the
instrumentation would look like an effect of the fault.

**Conclusion.** The simulation shows that failed attempts are repeated. It does not show that lost shuffle data is computed again, which the real kill does. Use the
real kill if your question is about shuffle or cache loss. The recovery times come from a laptop and a tiny job, so they do not carry over to a cluster.

## Other faults

| Fault | What is real | What is missing |
|---|---|---|
| Task exception | a real exception in a Python worker, a real retry by Spark | failures inside the JVM |
| Worker crash | the Python worker process really exits | memory kills by the operating system or a container |
| UDF failure | the real function is wrapped and runs on the workers | - |
| Corrupt data, skew, schema drift | real Spark expressions on real rows | errors of a source system while it writes |
| Service and storage errors | real Python exceptions with error numbers and status codes | the network, client libraries and their own retries |
| Network faults | a real TCP connection is reset, delayed or swallowed by a proxy | packet loss, DNS failures |
| Checkpoint damage | real files are deleted or truncated | partial writes of an object store |
| Driver kill | a real process tree is killed | loss of the machine and its local disk |
| Memory error at a boundary | the exception type | any memory use |
| CPU, memory and disk load | real load by helper processes | limits enforced by a container |
| Streaming faults | a real query fails, restarts and replays from its checkpoint | Kafka, stateful store corruption |

Nothing here has been compared with incidents from production systems.
