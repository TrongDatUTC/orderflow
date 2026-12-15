using OrderFlow.Contracts;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;
using OrderFlow.Orders.Infrastructure;

namespace Orders.Tests;

public class CreateOrderHandlerTests
{
    private sealed class FakeInventory(StockCheck reply) : IInventoryClient
    {
        public int Calls;
        public Task<StockCheck> CheckAsync(string sku, int quantity, CancellationToken ct)
        {
            Calls++;
            return Task.FromResult(reply);
        }
    }

    private sealed class FakePublisher : IOrderEventPublisher
    {
        public List<OrderCreated> Published { get; } = new();
        public Task PublishAsync(OrderCreated evt, CancellationToken ct)
        {
            Published.Add(evt);
            return Task.CompletedTask;
        }
    }

    private static (CreateOrderHandler Handler, FakeInventory Inv, FakePublisher Pub, InMemoryOrderStore Store) Build(StockCheck stock)
    {
        var inv = new FakeInventory(stock);
        var pub = new FakePublisher();
        var store = new InMemoryOrderStore();
        return (new CreateOrderHandler(inv, store, pub, TimeProvider.System), inv, pub, store);
    }

    [Fact]
    public async Task Accepts_order_stores_it_and_publishes_event()
    {
        var (handler, _, pub, store) = Build(new StockCheck(true, 10));

        var result = await handler.HandleAsync(new CreateOrderCommand("KEYBOARD", 2));

        Assert.True(result.Success);
        Assert.Equal(201, result.StatusCode);
        Assert.NotNull(store.Get(result.Order!.Id));
        var evt = Assert.Single(pub.Published);
        Assert.Equal(result.Order.Id, evt.OrderId);
        Assert.Equal(2, evt.Quantity);
    }

    [Fact]
    public async Task Rejects_when_stock_is_insufficient_and_publishes_nothing()
    {
        var (handler, _, pub, store) = Build(new StockCheck(false, 1));

        var result = await handler.HandleAsync(new CreateOrderCommand("MONITOR", 5));

        Assert.False(result.Success);
        Assert.Equal(409, result.StatusCode);
        Assert.Empty(pub.Published);
        Assert.Empty(store.List());
    }

    [Theory]
    [InlineData("", 1)]
    [InlineData("  ", 1)]
    [InlineData("MOUSE", 0)]
    [InlineData("MOUSE", -3)]
    public async Task Rejects_invalid_input_without_calling_inventory(string sku, int quantity)
    {
        var (handler, inv, pub, _) = Build(new StockCheck(true, 10));

        var result = await handler.HandleAsync(new CreateOrderCommand(sku, quantity));

        Assert.Equal(400, result.StatusCode);
        Assert.Equal(0, inv.Calls);
        Assert.Empty(pub.Published);
    }
}
