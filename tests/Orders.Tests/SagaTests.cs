using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OrderFlow.Contracts;
using OrderFlow.Inventory;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;

namespace Orders.Tests;

public class SagaTests
{
    private readonly TestDb _db = new();

    private async Task<Guid> PendingOrder()
    {
        var result = await new CreateOrderHandler(new FakeInventory(), _db.Create(), TimeProvider.System)
            .HandleAsync(new CreateOrderCommand("MONITOR", 1));
        return result.Order!.Id;
    }

    private async Task<Order> Reload(Guid id)
    {
        using var db = _db.Create();
        return await db.Orders.SingleAsync(o => o.Id == id);
    }

    [Fact]
    public async Task Reserved_result_confirms_the_order()
    {
        var id = await PendingOrder();
        await new ApplyInventoryResultHandler(_db.Create()).HandleAsync(new InventoryResult(id, true, null));
        Assert.Equal(OrderStatus.Confirmed, (await Reload(id)).Status);
    }

    [Fact]
    public async Task Rejected_result_compensates_by_rejecting_the_order_with_a_reason()
    {
        var id = await PendingOrder();
        await new ApplyInventoryResultHandler(_db.Create()).HandleAsync(new InventoryResult(id, false, "out of stock"));

        var order = await Reload(id);
        Assert.Equal(OrderStatus.Rejected, order.Status);
        Assert.Equal("out of stock", order.RejectionReason);
    }

    [Fact]
    public async Task Duplicate_or_late_results_do_not_change_a_decided_order()
    {
        var id = await PendingOrder();
        await new ApplyInventoryResultHandler(_db.Create()).HandleAsync(new InventoryResult(id, true, null));
        await new ApplyInventoryResultHandler(_db.Create()).HandleAsync(new InventoryResult(id, false, "late"));

        Assert.Equal(OrderStatus.Confirmed, (await Reload(id)).Status);
    }

    [Fact]
    public async Task Unknown_order_is_ignored()
    {
        await new ApplyInventoryResultHandler(_db.Create()).HandleAsync(new InventoryResult(Guid.NewGuid(), true, null));
    }

    // ---- Inventory side ----

    [Fact]
    public async Task Inventory_reserves_and_publishes_a_positive_result()
    {
        var stock = new StockStore();
        var pub = new FakePublisher();
        var id = Guid.NewGuid();

        await new InventoryOrderHandler(stock, pub).HandleAsync(new OrderCreated(id, "MONITOR", 4, DateTimeOffset.UtcNow), default);

        var sent = Assert.Single(pub.Sent);
        Assert.Equal(InventoryResult.Topic, sent.Topic);
        var result = JsonSerializer.Deserialize<InventoryResult>(sent.Value)!;
        Assert.True(result.Reserved);
        Assert.Equal(6, stock.OnHand("MONITOR"));
    }

    [Fact]
    public async Task Two_orders_racing_for_the_last_items_cannot_both_win()
    {
        var stock = new StockStore(); // 10 monitors
        var pub = new FakePublisher();
        var handler = new InventoryOrderHandler(stock, pub);

        await handler.HandleAsync(new OrderCreated(Guid.NewGuid(), "MONITOR", 8, DateTimeOffset.UtcNow), default);
        await handler.HandleAsync(new OrderCreated(Guid.NewGuid(), "MONITOR", 8, DateTimeOffset.UtcNow), default);

        var results = pub.Sent.Select(m => JsonSerializer.Deserialize<InventoryResult>(m.Value)!).ToList();
        Assert.Equal(new[] { true, false }, results.Select(r => r.Reserved));
        Assert.Contains("insufficient stock", results[1].Reason);
        Assert.Equal(2, stock.OnHand("MONITOR"));
    }

    [Fact]
    public async Task Redelivered_event_resends_the_same_decision_without_reserving_twice()
    {
        var stock = new StockStore();
        var pub = new FakePublisher();
        var handler = new InventoryOrderHandler(stock, pub);
        var evt = new OrderCreated(Guid.NewGuid(), "MOUSE", 5, DateTimeOffset.UtcNow);

        await handler.HandleAsync(evt, default);
        await handler.HandleAsync(evt, default);

        Assert.Equal(95, stock.OnHand("MOUSE"));
        Assert.Equal(2, pub.Sent.Count);
        Assert.Equal(pub.Sent[0].Value, pub.Sent[1].Value);
    }

    [Fact]
    public async Task Failed_result_publish_followed_by_redelivery_still_ends_with_one_reservation()
    {
        var stock = new StockStore();
        var pub = new FakePublisher { BrokerDown = true };
        var handler = new InventoryOrderHandler(stock, pub);
        var evt = new OrderCreated(Guid.NewGuid(), "KEYBOARD", 2, DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<InvalidOperationException>(() => handler.HandleAsync(evt, default));
        pub.BrokerDown = false;
        await handler.HandleAsync(evt, default);

        Assert.Equal(48, stock.OnHand("KEYBOARD"));
        Assert.Single(pub.Sent);
    }
}
