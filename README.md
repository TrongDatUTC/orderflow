# OrderFlow: event-driven microservices on .NET

[![CI](https://github.com/TrongDatUTC/orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/TrongDatUTC/orderflow/actions/workflows/ci.yml)
![.NET](https://img.shields.io/badge/.NET-8.0-512BD4?logo=dotnet)
![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20?logo=apachekafka)
![gRPC](https://img.shields.io/badge/gRPC-protobuf-244c5a)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

A small but realistic two-service system that combines the patterns from my other repos: **CQRS**, **gRPC** for synchronous calls and **Kafka** for asynchronous events.

- **Orders.Api**: REST API. Accepts an order, asks Inventory whether stock exists (gRPC), stores the order and publishes an `OrderCreated` event (Kafka).
- **Inventory.Service**: exposes `CheckStock` over gRPC and consumes `OrderCreated` events to reserve stock.

## Architecture

```mermaid
flowchart LR
    Client -->|POST /orders| Orders[Orders.Api]
    Orders -->|"gRPC CheckStock (sync)"| Inventory[Inventory.Service]
    Orders -->|"order + outbox row, one transaction"| PG[(PostgreSQL)]
    PG -.->|outbox relay| K1[(Kafka: orders.created)]
    K1 --> Inventory
    Inventory -->|"Reserved / Rejected"| K2[(Kafka: inventory.results)]
    K2 --> Orders
    K1 -.->|retries exhausted or poison| DLQ[(orders.created.dlq)]
    Client -->|GET /orders| Orders
```

An order starts as `Pending`, then becomes `Confirmed` when Inventory reserves the stock or `Rejected` (compensation) when it cannot.

**Why both gRPC and Kafka?** The stock check must answer *now*, so the caller gets an immediate 409 when stock is short: a synchronous gRPC call with a 3 s deadline. Reserving stock does not need to block the caller, so it is an event, which also decouples the two services at runtime.

### Reliability patterns

| Pattern | Where | What it prevents |
|---|---|---|
| **Transactional outbox** | `CreateOrderHandler`, `OutboxDispatcher` | Order saved but event lost (or the reverse) when Kafka is down or the process crashes |
| **Idempotent consumers** | `StockStore`, `ApplyInventoryResultHandler` | Double reservation when a message is delivered twice |
| **Retry with exponential backoff** | `MessageProcessor` | Transient errors becoming data loss |
| **Dead-letter topic** | `MessageProcessor` | One bad message blocking a partition forever |
| **Commit offset after processing** | `KafkaConsumerRunner` | Message loss on consumer crash |
| **Saga with compensation** | `InventoryResult` -> `ApplyInventoryResultHandler` | Two orders both taking the last item |
| **Deadline + 503** | `GrpcInventoryClient` | Threads hanging on a dead dependency |

Full scenario table, with the test that proves each one: **[docs/FAILURE_MODES.md](docs/FAILURE_MODES.md)**.

### Design decisions

| Decision | Reason |
|---|---|
| Commands and queries split (`CreateOrderHandler` / `OrderQueries`) | The write side has side effects; the read side has none |
| Reliability code in its own `Messaging` library | Retry, DLQ and the consumer loop are reusable and tested without Kafka |
| Producer uses `Acks.All` + idempotence, key = order id | No duplicates from retries; per-order ordering inside a partition |
| Shared `Contracts` project holds the `.proto` and event types | One source of truth for both services |

## Run

Requires Docker.

```bash
docker compose up --build
```

Then, with the stack up (Swagger UI is at <http://localhost:8080/swagger>):

```bash
# accepted: 201 (status Pending, then Confirmed a moment later)
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"sku":"KEYBOARD","quantity":2}'

# rejected: 409, only 10 monitors in stock
curl -i -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"sku":"MONITOR","quantity":50}'

curl http://localhost:8080/orders      # statuses: Pending -> Confirmed / Rejected
docker compose logs inventory
```

Seed stock: `KEYBOARD` 50, `MOUSE` 100, `MONITOR` 10.

## Test

```bash
dotnet test tests/Orders.Tests
```

26 tests run against a real relational database (SQLite in memory) and fake brokers. They cover the outbox (atomic write, ordered publish, broker outage and recovery), retry/backoff and dead-lettering, the saga and compensation, and idempotent stock reservation.

CI runs the tests and builds both Docker images on every push. The full docker-compose stack is not exercised end to end in CI yet.

## Project layout

```
src/
  Contracts/          inventory.proto, OrderCreated event
  Orders.Api/         commands, queries, gRPC client, Kafka publisher
  Messaging/          retry, dead-letter, consumer loop, Kafka defaults
  Inventory.Service/  gRPC service, Kafka consumer, stock store
  Dlq.Cli/            orderflow-dlq tool (list / show / replay)
tests/Orders.Tests/   unit tests
```

## Tool: `orderflow-dlq`

A `dotnet tool` to **list, inspect and replay** dead-letter topics. Replay is a **dry run** unless you pass `--execute`.

```bash
dotnet run --project src/Dlq.Cli -- list   orders.created.dlq
dotnet run --project src/Dlq.Cli -- replay orders.created.dlq --all                 # prints what would be sent
dotnet run --project src/Dlq.Cli -- replay orders.created.dlq --all --execute
```

Details, safety notes and limits: [src/Dlq.Cli/README.md](src/Dlq.Cli/README.md). Tagging a release (`v0.1.0`) packs it and attaches it to a GitHub Release.

## Known limitations and roadmap

See [docs/FAILURE_MODES.md](docs/FAILURE_MODES.md#not-covered-be-aware) for the full list. Main points:

- Inventory state is in memory (lost on restart).
- Run a single Orders instance until the outbox relay uses `SKIP LOCKED`.
- [x] CLI to inspect and replay dead-lettered messages (see below)
- [ ] End-to-end test with Testcontainers
- [ ] OpenTelemetry tracing across the gRPC and Kafka hops

## License

[MIT](LICENSE)
