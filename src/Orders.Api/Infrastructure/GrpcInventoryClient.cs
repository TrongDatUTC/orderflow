using OrderFlow.Contracts.Inventory;

namespace OrderFlow.Orders.Infrastructure;

public sealed class GrpcInventoryClient(InventoryService.InventoryServiceClient client) : IInventoryClient
{
    public async Task<StockCheck> CheckAsync(string sku, int quantity, CancellationToken ct)
    {
        var reply = await client.CheckStockAsync(
            new CheckStockRequest { Sku = sku, Quantity = quantity },
            deadline: DateTime.UtcNow.AddSeconds(3),
            cancellationToken: ct);
        return new StockCheck(reply.Available, reply.OnHand);
    }
}
