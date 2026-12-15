using System.Text.Json;
using OrderFlow.Contracts;

namespace OrderFlow.Orders.Commands;

public sealed record CreateOrderCommand(string Sku, int Quantity);

public sealed record CreateOrderResult(bool Success, Order? Order, string? Error, int StatusCode)
{
    public static CreateOrderResult Ok(Order o) => new(true, o, null, 201);
    public static CreateOrderResult Fail(string error, int code) => new(false, null, error, code);
}

/// <summary>
/// Write side. Validates, asks Inventory (gRPC), then saves the order AND an outbox row in ONE transaction.
/// Nothing is sent to Kafka here: the outbox relay does that, so a broker outage cannot lose or orphan an order.
/// </summary>
public sealed class CreateOrderHandler(IInventoryClient inventory, OrdersDbContext db, TimeProvider clock)
{
    public async Task<CreateOrderResult> HandleAsync(CreateOrderCommand cmd, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(cmd.Sku))
            return CreateOrderResult.Fail("sku is required", 400);
        if (cmd.Quantity <= 0)
            return CreateOrderResult.Fail("quantity must be greater than zero", 400);

        StockCheck stock;
        try
        {
            stock = await inventory.CheckAsync(cmd.Sku, cmd.Quantity, ct);
        }
        catch (InventoryUnavailableException)
        {
            return CreateOrderResult.Fail("inventory service unavailable, please retry", 503);
        }
        if (!stock.Available)
            return CreateOrderResult.Fail($"insufficient stock for '{cmd.Sku}' (on hand: {stock.OnHand})", 409);

        var now = clock.GetUtcNow().UtcDateTime;
        var order = new Order { Id = Guid.NewGuid(), Sku = cmd.Sku, Quantity = cmd.Quantity, CreatedAt = now, Status = OrderStatus.Pending };
        var evt = new OrderCreated(order.Id, order.Sku, order.Quantity, new DateTimeOffset(now, TimeSpan.Zero));

        db.Orders.Add(order);
        db.Outbox.Add(new OutboxMessage
        {
            Topic = OrderCreated.Topic,
            Key = order.Id.ToString(), // same key => same partition => per-order ordering
            Payload = JsonSerializer.Serialize(evt),
            CreatedAt = now,
        });
        await db.SaveChangesAsync(ct); // single transaction

        return CreateOrderResult.Ok(order);
    }
}
