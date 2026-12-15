using OrderFlow.Inventory;

namespace Orders.Tests;

public class StockStoreTests
{
    [Fact]
    public void Reserve_decrements_stock()
    {
        var stock = new StockStore();
        var before = stock.OnHand("KEYBOARD");

        Assert.True(stock.Reserve(Guid.NewGuid(), "KEYBOARD", 3));

        Assert.Equal(before - 3, stock.OnHand("KEYBOARD"));
    }

    [Fact]
    public void Reserve_is_idempotent_per_order_id()
    {
        var stock = new StockStore();
        var orderId = Guid.NewGuid();
        var before = stock.OnHand("MOUSE");

        Assert.True(stock.Reserve(orderId, "MOUSE", 4));
        Assert.False(stock.Reserve(orderId, "MOUSE", 4));

        Assert.Equal(before - 4, stock.OnHand("MOUSE"));
    }

    [Fact]
    public void Stock_never_goes_negative()
    {
        var stock = new StockStore();
        stock.Reserve(Guid.NewGuid(), "MONITOR", 999);
        Assert.Equal(0, stock.OnHand("MONITOR"));
    }
}
