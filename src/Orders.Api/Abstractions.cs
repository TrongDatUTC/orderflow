using OrderFlow.Contracts;

namespace OrderFlow.Orders;

public sealed record StockCheck(bool Available, int OnHand);

/// <summary>Synchronous call to the Inventory service (gRPC).</summary>
public interface IInventoryClient
{
    Task<StockCheck> CheckAsync(string sku, int quantity, CancellationToken ct);
}

/// <summary>Asynchronous event publication (Kafka).</summary>
public interface IOrderEventPublisher
{
    Task PublishAsync(OrderCreated evt, CancellationToken ct);
}

/// <summary>Read/write store. Swap the in-memory implementation for a real database.</summary>
public interface IOrderStore
{
    void Add(Order order);
    Order? Get(Guid id);
    IReadOnlyList<Order> List();
}
