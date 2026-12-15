namespace OrderFlow.Orders;

public sealed record Order(Guid Id, string Sku, int Quantity, DateTimeOffset CreatedAt, string Status);
