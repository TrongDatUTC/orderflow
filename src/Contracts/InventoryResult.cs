namespace OrderFlow.Contracts;

/// <summary>Outcome of a stock reservation. Reserved=false triggers compensation: the order is rejected.</summary>
public sealed record InventoryResult(Guid OrderId, bool Reserved, string? Reason)
{
    public const string Topic = "inventory.results";
}
