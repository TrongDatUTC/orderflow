using System.Collections.Concurrent;

namespace OrderFlow.Inventory;

/// <summary>Thread-safe in-memory stock with idempotent reservation per order id.</summary>
public sealed class StockStore
{
    private readonly ConcurrentDictionary<string, int> _stock = new(StringComparer.OrdinalIgnoreCase)
    {
        ["KEYBOARD"] = 50,
        ["MOUSE"] = 100,
        ["MONITOR"] = 10,
    };
    private readonly ConcurrentDictionary<Guid, bool> _processed = new();
    private readonly object _lock = new();

    public int OnHand(string sku) => _stock.GetValueOrDefault(sku);

    /// <summary>Returns false if this order was already applied (at-least-once delivery safe).</summary>
    public bool Reserve(Guid orderId, string sku, int quantity)
    {
        lock (_lock)
        {
            if (!_processed.TryAdd(orderId, true)) return false;
            _stock[sku] = Math.Max(0, OnHand(sku) - quantity);
            return true;
        }
    }
}
