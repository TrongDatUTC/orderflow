using Microsoft.EntityFrameworkCore;
using OrderFlow.Messaging;

namespace OrderFlow.Orders.Infrastructure;

public sealed record DispatchResult(int Published, bool Failed);

/// <summary>
/// Publishes pending outbox rows in insertion order. If one fails it stops, so later messages never
/// overtake it. Delivery is at-least-once: a crash between publish and mark can republish a row,
/// which is safe because consumers are idempotent.
/// </summary>
public sealed class OutboxDispatcher(OrdersDbContext db, IMessagePublisher publisher, TimeProvider clock)
{
    public const int BatchSize = 50;

    public async Task<DispatchResult> DispatchOnceAsync(CancellationToken ct)
    {
        var batch = await db.Outbox
            .Where(m => m.PublishedAt == null)
            .OrderBy(m => m.Seq)
            .Take(BatchSize)
            .ToListAsync(ct);

        var published = 0;
        var failed = false;
        foreach (var message in batch)
        {
            try
            {
                await publisher.PublishAsync(message.Topic, message.Key, message.Payload, null, ct);
                message.PublishedAt = clock.GetUtcNow().UtcDateTime;
                message.LastError = null;
                published++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                message.Attempts++;
                message.LastError = ex.Message.Length > 500 ? ex.Message[..500] : ex.Message;
                failed = true;
                break;
            }
            finally
            {
                // Persist progress per message so a crash never loses the "already published" mark.
                await db.SaveChangesAsync(CancellationToken.None);
            }
        }
        return new DispatchResult(published, failed);
    }
}
