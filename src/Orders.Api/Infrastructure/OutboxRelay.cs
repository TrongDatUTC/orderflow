namespace OrderFlow.Orders.Infrastructure;

/// <summary>Background loop that drains the outbox. Run ONE instance (see docs/FAILURE_MODES.md).</summary>
public sealed class OutboxRelay(IServiceScopeFactory scopes, ILogger<OutboxRelay> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var wait = TimeSpan.FromMilliseconds(500);
            try
            {
                using var scope = scopes.CreateScope();
                var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchOnceAsync(ct);
                if (result.Failed) { wait = TimeSpan.FromSeconds(2); logger.LogWarning("Outbox publish failed; will retry"); }
                else if (result.Published > 0) wait = TimeSpan.Zero;
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox relay error");
                wait = TimeSpan.FromSeconds(2);
            }

            try { await Task.Delay(wait, ct); } catch (OperationCanceledException) { break; }
        }
    }
}
