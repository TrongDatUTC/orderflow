using Microsoft.EntityFrameworkCore;

namespace OrderFlow.Orders.Queries;

/// <summary>Read side: no side effects, never touches Kafka or Inventory.</summary>
public sealed class OrderQueries(OrdersDbContext db)
{
    public Task<Order?> GetByIdAsync(Guid id, CancellationToken ct) =>
        db.Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id, ct);

    public Task<List<Order>> ListAsync(CancellationToken ct) =>
        db.Orders.AsNoTracking().OrderByDescending(o => o.CreatedAt).Take(100).ToListAsync(ct);
}
