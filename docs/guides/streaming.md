# Structured Streaming

```python
--8<-- "examples/25_streaming_restart.py"
```

Each batch of events becomes one JSON file and one micro-batch. The query is restarted from its own temporary checkpoint. The history of a
real query is never touched.

| Scenario | What happens |
|---|---|
| `query_restart` | the sink fails before it writes, and the query restarts |
| `sink_failure_after_write` | the sink fails after it has written, so the batch is replayed |
| `checkpoint_loss` | the checkpoint directory is deleted before the restart, so everything is replayed |
| `source_interruption` | events arrive late |
| `duplicate_events`, `malformed_events`, `out_of_order` | the input files are changed |

`idempotent_sink` overwrites one directory per batch identifier; `append_sink` appends. Pass `sink=your_function(df, batch_id, path)` to test your
own. Spark guarantees that a batch is processed at least once by `foreachBatch`, so an exactly-once result depends on the sink.

Kafka is not involved. Consumer groups, offsets and broker failures are outside of what these experiments show.
