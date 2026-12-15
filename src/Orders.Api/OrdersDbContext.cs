using Microsoft.EntityFrameworkCore;

namespace OrderFlow.Orders;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Order>(e =>
        {
            e.HasKey(o => o.Id);
            e.Property(o => o.Sku).HasMaxLength(64);
            e.Property(o => o.Status).HasMaxLength(16);
        });
        b.Entity<OutboxMessage>(e =>
        {
            e.HasKey(m => m.Seq);
            e.HasIndex(m => m.PublishedAt);
        });
    }
}
