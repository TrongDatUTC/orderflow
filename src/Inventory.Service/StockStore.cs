using System.Collections.Concurrent;

namespace OrderFlow.Inventory;

public sealed record Reservation(bool Reserved, string? Reason, bool Duplicate = false);

/// <summary>
/// Thread-safe in-memory stock. Check-and-reserve is atomic, so two orders can never both take the last
/// item. The outcome of each order id is remembered, so a redelivered event gets the SAME answer again.
/// </summary>
public sealed class StockStore
{
    private readonly ConcurrentDictionary<string, int> _stock = new(StringComparer.OrdinalIgnoreCase)
    {
        ["KEYBOARD"] = 50,
        ["MOUSE"] = 100,
        ["MONITOR"] = 10,
    };
    private readonly Dictionary<Guid, Reservation> _outcomes = new();
    private readonly object _lock = new();

    public int OnHand(string sku) => _stock.GetValueOrDefault(sku);

    public Reservation Reserve(Guid orderId, string sku, int quantity)
    {
        lock (_lock)
        {
            if (_outcomes.TryGetValue(orderId, out var previous))
                return previous with { Duplicate = true };

            var onHand = OnHand(sku);
            var outcome = onHand >= quantity
                ? new Reservation(true, null)
                : new Reservation(false, $"insufficient stock for '{sku}' (on hand: {onHand}, requested: {quantity})");
            if (outcome.Reserved) _stock[sku] = onHand - quantity;
            _outcomes[orderId] = outcome;
            return outcome;
        }
    }
}
