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
    Orders -->|"OrderCreated (async)"| Kafka[(Kafka: orders.created)]
    Kafka -->|consumer group 'inventory'| Inventory
    Client -->|GET /orders| Orders
```

**Why both gRPC and Kafka?** The stock check must answer *now* so the caller gets an immediate 409 when stock is short, so it is a synchronous gRPC call with a 3 s deadline. Reserving stock does not need to block the caller, so it is an event, which also decouples the two services at runtime.

### Design decisions

| Decision | Reason |
|---|---|
| Commands and queries split (`CreateOrderHandler` / `OrderQueries`) | The write side has side effects (gRPC, Kafka); the read side has none |
| Handler depends on three small interfaces (`IInventoryClient`, `IOrderEventPublisher`, `IOrderStore`) | Business logic is unit-testable without Kafka or gRPC |
| Producer uses `Acks.All` + idempotence, key = order id | No duplicates from retries; per-order ordering inside a partition |
| Consumer commits offsets **after** processing | At-least-once delivery |
| `StockStore.Reserve` is idempotent per order id | Makes at-least-once safe: a redelivered event is ignored |
| Shared `Contracts` project holds the `.proto` and event type | One source of truth for both services |

## Run

Requires Docker.

```bash
docker compose up --build
```

Then, with the stack up (Swagger UI is at <http://localhost:8080/swagger>):

```bash
# accepted: 201, then Inventory logs "reserved"
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"sku":"KEYBOARD","quantity":2}'

# rejected: 409, only 10 monitors in stock
curl -i -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"sku":"MONITOR","quantity":50}'

curl http://localhost:8080/orders
docker compose logs inventory
```

Seed stock: `KEYBOARD` 50, `MOUSE` 100, `MONITOR` 10.

## Test

```bash
dotnet test tests/Orders.Tests
```

Covers the order command (accept, reject on low stock, input validation: nothing is published on failure) and the stock store (decrement, idempotency, never negative).

CI runs the tests and builds both Docker images on every push. The full docker-compose stack is not exercised end to end in CI yet.

## Project layout

```
src/
  Contracts/          inventory.proto, OrderCreated event
  Orders.Api/         commands, queries, gRPC client, Kafka publisher
  Inventory.Service/  gRPC service, Kafka consumer, stock store
tests/Orders.Tests/   unit tests
```

## Known limitations and roadmap

- The stock check does **not** reserve stock, so two concurrent orders can both pass the check. A proper fix is a reservation step or a saga with compensation (`OrderRejected`).
- Orders and stock are in memory; they are lost on restart. Next: PostgreSQL via EF Core.
- No outbox: if Kafka publishing fails after the order is stored, they diverge. Next: transactional outbox.
- [ ] End-to-end test with Testcontainers
- [ ] OpenTelemetry tracing across the gRPC and Kafka hops

## License

[MIT](LICENSE)
