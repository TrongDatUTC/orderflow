using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using OrderFlow.Messaging;

namespace Orders.Tests;

public class MessageProcessorTests
{
    private static readonly MessageContext Message = new("orders.created", "k1", "{}", 2, 41);

    private static (MessageProcessor Processor, FakePublisher Dlq, List<TimeSpan> Delays) Build(int maxAttempts = 3)
    {
        var dlq = new FakePublisher();
        var delays = new List<TimeSpan>();
        var processor = new MessageProcessor(dlq, new RetryOptions(maxAttempts, TimeSpan.FromMilliseconds(100)),
            NullLogger.Instance, (d, _) => { delays.Add(d); return Task.CompletedTask; });
        return (processor, dlq, delays);
    }

    [Fact]
    public async Task Success_on_first_try_does_not_retry_or_dead_letter()
    {
        var (processor, dlq, delays) = Build();

        var outcome = await processor.ProcessAsync(Message, _ => Task.CompletedTask, default);

        Assert.Equal(ProcessOutcome.Succeeded, outcome);
        Assert.Empty(dlq.Sent);
        Assert.Empty(delays);
    }

    [Fact]
    public async Task Transient_failure_is_retried_with_exponential_backoff()
    {
        var (processor, dlq, delays) = Build();
        var calls = 0;

        var outcome = await processor.ProcessAsync(Message, _ =>
        {
            if (++calls < 3) throw new InvalidOperationException("db timeout");
            return Task.CompletedTask;
        }, default);

        Assert.Equal(ProcessOutcome.Succeeded, outcome);
        Assert.Equal(3, calls);
        Assert.Equal(new[] { TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(200) }, delays);
        Assert.Empty(dlq.Sent);
    }

    [Fact]
    public async Task Persistent_failure_goes_to_dlq_with_diagnostic_headers()
    {
        var (processor, dlq, _) = Build(maxAttempts: 3);
        var calls = 0;

        var outcome = await processor.ProcessAsync(Message, _ =>
        {
            calls++;
            throw new InvalidOperationException("always broken");
        }, default);

        Assert.Equal(ProcessOutcome.DeadLettered, outcome);
        Assert.Equal(3, calls);
        var sent = Assert.Single(dlq.Sent);
        Assert.Equal("orders.created.dlq", sent.Topic);
        Assert.Equal("k1", sent.Key);
        Assert.Equal("{}", sent.Value);
        Assert.Equal("3", sent.Headers!["dlq-attempts"]);
        Assert.Equal("orders.created", sent.Headers["dlq-source-topic"]);
        Assert.Equal("2", sent.Headers["dlq-source-partition"]);
        Assert.Equal("41", sent.Headers["dlq-source-offset"]);
        Assert.Contains("always broken", sent.Headers["dlq-error"]);
    }

    public static IEnumerable<object[]> PoisonExceptions() =>
    [
        [new Func<Exception>(() => new JsonException("bad payload"))],
        [new Func<Exception>(() => new PoisonMessageException("bad payload"))],
    ];

    [Theory]
    [MemberData(nameof(PoisonExceptions))]
    public async Task Poison_message_is_dead_lettered_immediately_without_retries(Func<Exception> makeException)
    {
        var (processor, dlq, delays) = Build();
        var calls = 0;

        var outcome = await processor.ProcessAsync(Message, _ =>
        {
            calls++;
            throw makeException();
        }, default);

        Assert.Equal(ProcessOutcome.DeadLettered, outcome);
        Assert.Equal(1, calls);
        Assert.Empty(delays);
        Assert.Equal("1", Assert.Single(dlq.Sent).Headers!["dlq-attempts"]);
    }

    [Fact]
    public async Task If_the_dead_letter_publish_fails_the_error_propagates_so_the_offset_is_not_committed()
    {
        var (processor, dlq, _) = Build(maxAttempts: 1);
        dlq.BrokerDown = true;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            processor.ProcessAsync(Message, _ => throw new Exception("boom"), default));
    }

    [Fact]
    public async Task Cancellation_is_not_treated_as_a_failure()
    {
        var (processor, dlq, _) = Build();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            processor.ProcessAsync(Message, ct => Task.FromCanceled(ct), cts.Token));
        Assert.Empty(dlq.Sent);
    }
}
