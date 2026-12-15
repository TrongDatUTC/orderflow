# orderflow-dlq

Inspect and replay Kafka **dead-letter topics** (`<topic>.dlq`) written by the OrderFlow `Messaging` library.

```bash
dotnet tool install -g OrderFlow.Dlq      # once published; or: dotnet pack, then install from the local source
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092

orderflow-dlq list   orders.created.dlq
orderflow-dlq show   orders.created.dlq --partition 0 --offset 3
orderflow-dlq replay orders.created.dlq --all                      # DRY RUN: prints what would be sent
orderflow-dlq replay orders.created.dlq --all --execute            # really publishes
orderflow-dlq replay orders.created.dlq --partition 0 --offset 3 --execute
orderflow-dlq replay orders.created.dlq --all --error "timeout" --execute
```

## Safety

- **Dry run by default.** Nothing is published without `--execute`.
- **Read-only inspection.** `list`/`show` use a throw-away consumer group and never commit offsets, so real consumers are not affected.
- **Stops at the first failed publish**, so records are not skipped silently and order is preserved.
- Replayed messages keep their **key** (same partition, same ordering) and get a `replayed-from` header pointing at the dead-letter record.

## Limits

- Kafka cannot delete a single record. The dead-letter topic is not cleaned up, so replaying the same record twice **publishes it twice**. This is safe only when the consumer is idempotent (OrderFlow's are). Use `--partition/--offset` or `--error` to replay selectively.
- A message that fails again goes back to the dead-letter topic with fresh headers.
- Fix the cause *before* replaying, otherwise you just re-dead-letter the same messages.
