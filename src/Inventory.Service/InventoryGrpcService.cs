using Grpc.Core;
using OrderFlow.Contracts.Inventory;

namespace OrderFlow.Inventory;

public sealed class InventoryGrpcService(StockStore stock) : InventoryService.InventoryServiceBase
{
    public override Task<CheckStockReply> CheckStock(CheckStockRequest request, ServerCallContext context)
    {
        var onHand = stock.OnHand(request.Sku);
        return Task.FromResult(new CheckStockReply { Available = onHand >= request.Quantity, OnHand = onHand });
    }
}
