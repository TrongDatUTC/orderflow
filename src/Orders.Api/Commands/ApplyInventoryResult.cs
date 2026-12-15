using OrderFlow.Contracts;

namespace OrderFlow.Orders.Commands;

/// <summary>
/// Saga step: applies Inventory's decision. Idempotent: only a Pending order can change state,
/// so redelivered or late events are ignored.
/// </summary>
public sealed class ApplyInventoryResultHandler(OrdersDbContext db)
{
    public async Task HandleAsync(InventoryResult result, CancellationToken ct = default)
    {
        var order = await db.Orders.FindAsync([result.OrderId], ct);
        if (order is null || order.Status != OrderStatus.Pending) return;

        order.Status = result.Reserved ? OrderStatus.Confirmed : OrderStatus.Rejected;
        order.RejectionReason = result.Reserved ? null : result.Reason;
        await db.SaveChangesAsync(ct);
    }
}
