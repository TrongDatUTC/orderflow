using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using OrderFlow.Messaging;
using OrderFlow.Orders;

namespace Orders.Tests;

/// <summary>Real relational database (SQLite in memory) so transactions and queries behave like production.</summary>
public sealed class TestDb : IDisposable
{
    private readonly SqliteConnection _connection = new("DataSource=:memory:");

    public TestDb()
    {
        _connection.Open();
        using var db = Create();
        db.Database.EnsureCreated();
    }

    public OrdersDbContext Create() =>
        new(new DbContextOptionsBuilder<OrdersDbContext>().UseSqlite(_connection).Options);

    public void Dispose() => _connection.Dispose();
}

public sealed record Published(string Topic, string Key, string Value, IReadOnlyDictionary<string, string>? Headers);

public sealed class FakePublisher : IMessagePublisher
{
    public List<Published> Sent { get; } = new();
    /// <summary>When true every publish throws, like an unreachable broker.</summary>
    public bool BrokerDown { get; set; }

    public Task PublishAsync(string topic, string key, string value, IReadOnlyDictionary<string, string>? headers = null, CancellationToken ct = default)
    {
        if (BrokerDown) throw new InvalidOperationException("broker unavailable");
        Sent.Add(new Published(topic, key, value, headers));
        return Task.CompletedTask;
    }
}

public sealed class FakeInventory(StockCheck? reply = null, bool down = false) : IInventoryClient
{
    public int Calls;
    public Task<StockCheck> CheckAsync(string sku, int quantity, CancellationToken ct)
    {
        Calls++;
        if (down) throw new InventoryUnavailableException("down");
        return Task.FromResult(reply ?? new StockCheck(true, 100));
    }
}
