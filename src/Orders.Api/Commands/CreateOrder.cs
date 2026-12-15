using OrderFlow.Contracts;

namespace OrderFlow.Orders.Commands;

public sealed record CreateOrderCommand(string Sku, int Quantity);

public sealed record CreateOrderResult(bool Success, Order? Order, string? Error, int StatusCode)
{
    public static CreateOrderResult Ok(Order o) => new(true, o, null, 201);
    public static CreateOrderResult Fail(string error, int code) => new(false, null, error, code);
}

/// <summary>Write side: validates, checks stock over gRPC, stores the order, publishes the event.</summary>
public sealed class CreateOrderHandler(
    IInventoryClient inventory,
    IOrderStore store,
    IOrderEventPublisher publisher,
    TimeProvider clock)
{
    public async Task<CreateOrderResult> HandleAsync(CreateOrderCommand cmd, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(cmd.Sku))
            return CreateOrderResult.Fail("sku is required", 400);
        if (cmd.Quantity <= 0)
            return CreateOrderResult.Fail("quantity must be greater than zero", 400);

        var stock = await inventory.CheckAsync(cmd.Sku, cmd.Quantity, ct);
        if (!stock.Available)
            return CreateOrderResult.Fail($"insufficient stock for '{cmd.Sku}' (on hand: {stock.OnHand})", 409);

        var order = new Order(Guid.NewGuid(), cmd.Sku, cmd.Quantity, clock.GetUtcNow(), "Created");
        store.Add(order);
        await publisher.PublishAsync(new OrderCreated(order.Id, order.Sku, order.Quantity, order.CreatedAt), ct);
        return CreateOrderResult.Ok(order);
    }
}
