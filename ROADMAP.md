# Roadmap

Nothing here is available yet. The order is a plan, not a promise.

## Next

- Validate PySpark 3.4, 3.5 and 4.1, and Linux and macOS, through the CI matrix.
- Worker event collection without a shared file system, so that synthetic faults can be confirmed on remote clusters.
- Test `ToxiproxyController` against a real server.
- Task counters for Structured Streaming jobs.

## Later

- An executor adapter for Kubernetes that acts only on pods of the current application in an allowed namespace.
- Kafka experiments against a disposable broker: replays, rebalances and broker loss.
- Spark Connect support for faults that need no `SparkContext`.
- OpenTelemetry spans for the experiment phases.
- More scenarios and rules. The long-term aim is 100 scenarios, 150 rules and 50 examples, and each one has to be tested.

## Not planned

- A way to run against production without the checks.
- Faults for systems the user does not own or has not registered.
- Automatic execution of experiments that an AI model proposes.
