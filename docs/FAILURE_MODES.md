# Failure modes

What happens when something breaks, which mechanism handles it, and how that is verified.

**Guarantee:** an accepted order is never lost and never applied twice. Messages are delivered **at least once**; every consumer is **idempotent**, so duplicates are harmless. Per-order ordering is preserved by keying every message with the order id.

## Message flow

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Orders.Api
    participant DB as PostgreSQL
    participant K as Kafka
    participant I as Inventory

    C->>O: POST /orders
    O->>I: gRPC CheckStock (3 s deadline)
    O->>DB: BEGIN; INSERT order(Pending); INSERT outbox; COMMIT
    O-->>C: 201 Created
    loop outbox relay
        O->>K: publish orders.created (ack=all)
        O->>DB: mark published
    end
    K->>I: orders.created
    I->>I: atomic check-and-reserve (idempotent per order id)
    I->>K: inventory.results (Reserved / Rejected)
    K->>O: inventory.results
    O->>DB: order -> Confirmed or Rejected
```

## Scenarios

| # | What fails | What happens | Mechanism | Verified by |
|---|---|---|---|---|
| 1 | Kafka is down when an order is placed | Order is still accepted (201). The event waits in the outbox and is published after recovery. No loss. | Transactional outbox | `OutboxDispatcherTests.Broker_outage_keeps_rows_pending_then_recovers_without_loss`, `CreateOrderHandlerTests.Accepted_order_and_outbox_row_are_saved_together` |
| 2 | Kafka stays down; several events pile up | They are published in the original order once it is back; a failing message blocks later ones. | Ordered relay that stops on first failure | `OutboxDispatcherTests.A_failing_message_blocks_later_ones...` |
| 3 | Orders crashes after publishing but before marking the row | The row is published again, so Inventory may see `OrderCreated` twice. Stock is reserved once. | At-least-once + idempotent consumer | `SagaTests.Redelivered_event_resends_the_same_decision_without_reserving_twice` |
| 4 | Inventory is unreachable during an order | `503`, nothing stored, the client can retry. | gRPC deadline mapped to `InventoryUnavailableException` | `CreateOrderHandlerTests.Inventory_outage_returns_503_and_stores_nothing` |
| 5 | A handler fails transiently (DB timeout, ...) | Retried up to 3 times with 100 ms, 200 ms, ... backoff. | `MessageProcessor` | `MessageProcessorTests.Transient_failure_is_retried_with_exponential_backoff` |
| 6 | A handler keeps failing | After the last attempt the message is copied to `<topic>.dlq` with headers (`dlq-error`, `dlq-attempts`, source topic/partition/offset) and the offset is committed, so the partition is not blocked. | Dead-letter topic | `MessageProcessorTests.Persistent_failure_goes_to_dlq_with_diagnostic_headers` |
| 7 | A malformed or unknown message arrives | Dead-lettered at once, no pointless retries. | Poison-message classification | `MessageProcessorTests.Poison_message_is_dead_lettered_immediately...` |
| 8 | The dead-letter publish itself fails | The error propagates, the offset is **not** committed, and the consumer seeks back and replays. | Commit-after-success | `MessageProcessorTests.If_the_dead_letter_publish_fails...` (the seek/replay loop is in `KafkaConsumerRunner`, not unit-tested) |
| 9 | Inventory cannot publish its decision | Offset not committed; on redelivery the stored outcome is re-sent, not re-applied. | Idempotent reservation outcome | `SagaTests.Failed_result_publish_followed_by_redelivery_still_ends_with_one_reservation` |
| 10 | Two orders race for the last items | Only one reserves. The other gets `Rejected` and the order is compensated (status `Rejected` with a reason). | Atomic check-and-reserve + saga | `SagaTests.Two_orders_racing_for_the_last_items_cannot_both_win`, `SagaTests.Rejected_result_compensates...` |
| 11 | Duplicate or late `InventoryResult` | Ignored; only a `Pending` order can change state. | Idempotent state transition | `SagaTests.Duplicate_or_late_results_do_not_change_a_decided_order` |

## Not covered (be aware)

- **Running real Kafka failover.** Compose runs one broker with replication factor 1, so broker failover is not exercised. The producer is configured for it (`acks=all`, idempotence), but that is relying on Kafka, not on a test here.
- **Several Orders instances.** The outbox relay selects unpublished rows without locking, so two instances would both publish (safe for consumers because of idempotency, but wasteful). For scale-out use `SELECT ... FOR UPDATE SKIP LOCKED`.
- **Inventory state is in memory.** A restart forgets stock and processed order ids. Redelivered events after a restart would be treated as new. Persist it before relying on this.
- **Replay is manual.** Use [`orderflow-dlq`](../src/Dlq.Cli/README.md) to inspect and replay dead-lettered messages (dry run by default). Fix the cause first, and remember Kafka cannot delete the dead-letter record, so replaying twice publishes twice.
- **`EnsureCreated` instead of migrations**, to keep the demo short.
- The full `docker compose` stack is built in CI but not run end to end there.

## Try it yourself

```bash
docker compose up --build -d

# 1. Kafka outage: orders are still accepted, events are held in the outbox
docker compose stop kafka
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{"sku":"MOUSE","quantity":1}'   # 201, status Pending
docker compose start kafka
curl localhost:8080/orders                                                                              # becomes Confirmed

# 2. Race for the last items: the second order is Rejected
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{"sku":"MONITOR","quantity":8}'
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{"sku":"MONITOR","quantity":8}'  # 201 or 409 depending on timing
curl localhost:8080/orders

# 3. Inventory outage: 503
docker compose stop inventory
curl -i -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{"sku":"MOUSE","quantity":1}'

# 4. Poison message: inspect the dead-letter topic
echo 'not json' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic orders.created
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders.created.dlq --from-beginning --property print.headers=true

# 5. Inspect and replay with the CLI (needs the broker reachable from the host, see src/Dlq.Cli/README.md)
dotnet run --project src/Dlq.Cli -- list orders.created.dlq --bootstrap localhost:9092
dotnet run --project src/Dlq.Cli -- replay orders.created.dlq --all            # dry run
```

> These commands have not been run end to end by the author yet; the behaviour above is what the unit tests assert.
