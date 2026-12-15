namespace OrderFlow.Orders;

public sealed record StockCheck(bool Available, int OnHand);

/// <summary>Thrown when the Inventory service cannot be reached in time.</summary>
public sealed class InventoryUnavailableException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Synchronous call to the Inventory service (gRPC).</summary>
public interface IInventoryClient
{
    Task<StockCheck> CheckAsync(string sku, int quantity, CancellationToken ct);
}
