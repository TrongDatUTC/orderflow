using System.Text.Json;
using OrderFlow.Contracts;
using OrderFlow.Messaging;

namespace OrderFlow.Inventory;

/// <summary>
/// Handles OrderCreated: reserve atomically, then publish the decision. If publishing fails the offset is
/// not committed; on redelivery Reserve returns the stored outcome, so the decision is re-sent, not re-applied.
/// </summary>
public sealed class InventoryOrderHandler(StockStore stock, IMessagePublisher publisher)
{
    public async Task HandleAsync(OrderCreated evt, CancellationToken ct)
    {
        var reservation = stock.Reserve(evt.OrderId, evt.Sku, evt.Quantity);
        var result = new InventoryResult(evt.OrderId, reservation.Reserved, reservation.Reason);
        await publisher.PublishAsync(InventoryResult.Topic, evt.OrderId.ToString(), JsonSerializer.Serialize(result), null, ct);
    }
}
