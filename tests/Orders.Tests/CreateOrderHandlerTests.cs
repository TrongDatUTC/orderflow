using Microsoft.EntityFrameworkCore;
using OrderFlow.Contracts;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;

namespace Orders.Tests;

public class CreateOrderHandlerTests
{
    private readonly TestDb _db = new();

    private CreateOrderHandler Handler(FakeInventory inv) => new(inv, _db.Create(), TimeProvider.System);

    [Fact]
    public async Task Accepted_order_and_outbox_row_are_saved_together()
    {
        var result = await Handler(new FakeInventory()).HandleAsync(new CreateOrderCommand("KEYBOARD", 2));

        Assert.True(result.Success);
        Assert.Equal(OrderStatus.Pending, result.Order!.Status);

        using var db = _db.Create();
        Assert.Equal(1, await db.Orders.CountAsync());
        var row = await db.Outbox.SingleAsync();
        Assert.Equal(OrderCreated.Topic, row.Topic);
        Assert.Equal(result.Order.Id.ToString(), row.Key);
        Assert.Null(row.PublishedAt);
        Assert.Contains(result.Order.Id.ToString(), row.Payload);
    }

    [Fact]
    public async Task Insufficient_stock_returns_409_and_stores_nothing()
    {
        var result = await Handler(new FakeInventory(new StockCheck(false, 1))).HandleAsync(new CreateOrderCommand("MONITOR", 5));

        Assert.Equal(409, result.StatusCode);
        using var db = _db.Create();
        Assert.Equal(0, await db.Orders.CountAsync());
        Assert.Equal(0, await db.Outbox.CountAsync());
    }

    [Fact]
    public async Task Inventory_outage_returns_503_and_stores_nothing()
    {
        var result = await Handler(new FakeInventory(down: true)).HandleAsync(new CreateOrderCommand("MOUSE", 1));

        Assert.Equal(503, result.StatusCode);
        using var db = _db.Create();
        Assert.Equal(0, await db.Orders.CountAsync());
        Assert.Equal(0, await db.Outbox.CountAsync());
    }

    [Theory]
    [InlineData("", 1)]
    [InlineData("  ", 1)]
    [InlineData("MOUSE", 0)]
    [InlineData("MOUSE", -3)]
    public async Task Invalid_input_returns_400_without_calling_inventory(string sku, int quantity)
    {
        var inv = new FakeInventory();
        var result = await Handler(inv).HandleAsync(new CreateOrderCommand(sku, quantity));

        Assert.Equal(400, result.StatusCode);
        Assert.Equal(0, inv.Calls);
    }
}
