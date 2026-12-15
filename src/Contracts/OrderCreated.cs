namespace OrderFlow.Contracts;

/// <summary>Event published to Kafka when an order is accepted.</summary>
public sealed record OrderCreated(Guid OrderId, string Sku, int Quantity, DateTimeOffset CreatedAt)
{
    public const string Topic = "orders.created";
}
