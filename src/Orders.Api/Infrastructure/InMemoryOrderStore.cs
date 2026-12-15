using System.Collections.Concurrent;

namespace OrderFlow.Orders.Infrastructure;

public sealed class InMemoryOrderStore : IOrderStore
{
    private readonly ConcurrentDictionary<Guid, Order> _orders = new();

    public void Add(Order order) => _orders[order.Id] = order;
    public Order? Get(Guid id) => _orders.GetValueOrDefault(id);
    public IReadOnlyList<Order> List() => _orders.Values.OrderByDescending(o => o.CreatedAt).ToList();
}
