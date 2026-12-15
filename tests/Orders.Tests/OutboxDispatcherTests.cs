using Microsoft.EntityFrameworkCore;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;
using OrderFlow.Orders.Infrastructure;

namespace Orders.Tests;

public class OutboxDispatcherTests
{
    private readonly TestDb _db = new();

    private async Task PlaceOrders(int count)
    {
        for (var i = 0; i < count; i++)
            await new CreateOrderHandler(new FakeInventory(), _db.Create(), TimeProvider.System)
                .HandleAsync(new CreateOrderCommand("MOUSE", i + 1));
    }

    private OutboxDispatcher Dispatcher(FakePublisher pub) => new(_db.Create(), pub, TimeProvider.System);

    [Fact]
    public async Task Publishes_pending_rows_in_order_and_marks_them()
    {
        await PlaceOrders(3);
        var pub = new FakePublisher();

        var result = await Dispatcher(pub).DispatchOnceAsync(default);

        Assert.Equal(3, result.Published);
        Assert.False(result.Failed);
        Assert.Equal(new[] { 1, 2, 3 }, pub.Sent.Select(m => System.Text.Json.JsonDocument.Parse(m.Value).RootElement.GetProperty("Quantity").GetInt32()));
        using var db = _db.Create();
        Assert.All(await db.Outbox.ToListAsync(), m => Assert.NotNull(m.PublishedAt));
    }

    [Fact]
    public async Task Does_not_republish_rows_that_were_already_published()
    {
        await PlaceOrders(2);
        var pub = new FakePublisher();
        await Dispatcher(pub).DispatchOnceAsync(default);

        var second = await Dispatcher(pub).DispatchOnceAsync(default);

        Assert.Equal(0, second.Published);
        Assert.Equal(2, pub.Sent.Count);
    }

    [Fact]
    public async Task Broker_outage_keeps_rows_pending_then_recovers_without_loss()
    {
        await PlaceOrders(2);
        var pub = new FakePublisher { BrokerDown = true };

        var during = await Dispatcher(pub).DispatchOnceAsync(default);

        Assert.True(during.Failed);
        Assert.Equal(0, during.Published);
        using (var db = _db.Create())
        {
            var rows = await db.Outbox.OrderBy(m => m.Seq).ToListAsync();
            Assert.All(rows, m => Assert.Null(m.PublishedAt));
            Assert.Equal(1, rows[0].Attempts);
            Assert.Contains("broker unavailable", rows[0].LastError);
        }

        pub.BrokerDown = false;
        var after = await Dispatcher(pub).DispatchOnceAsync(default);

        Assert.Equal(2, after.Published);
        Assert.Equal(2, pub.Sent.Count);
    }

    [Fact]
    public async Task A_failing_message_blocks_later_ones_so_order_is_preserved()
    {
        await PlaceOrders(2);
        var pub = new FakePublisher { BrokerDown = true };

        await Dispatcher(pub).DispatchOnceAsync(default);

        using var db = _db.Create();
        var rows = await db.Outbox.OrderBy(m => m.Seq).ToListAsync();
        Assert.Equal(1, rows[0].Attempts);
        Assert.Equal(0, rows[1].Attempts); // never attempted: it must not overtake the first
    }
}
