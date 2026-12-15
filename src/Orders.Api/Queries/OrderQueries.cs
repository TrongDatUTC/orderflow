namespace OrderFlow.Orders.Queries;

/// <summary>Read side: no side effects, never touches Kafka or Inventory.</summary>
public sealed class OrderQueries(IOrderStore store)
{
    public Order? GetById(Guid id) => store.Get(id);
    public IReadOnlyList<Order> List() => store.List();
}
