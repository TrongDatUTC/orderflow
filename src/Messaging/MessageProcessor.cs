using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace OrderFlow.Messaging;

public sealed record MessageContext(string Topic, string Key, string Value, int Partition, long Offset);

public sealed record RetryOptions(int MaxAttempts = 3, TimeSpan? BaseDelay = null)
{
    public TimeSpan Delay => BaseDelay ?? TimeSpan.FromMilliseconds(200);
}

/// <summary>Throw for a message that can never succeed (malformed, unknown schema). It is dead-lettered without retries.</summary>
public sealed class PoisonMessageException(string message, Exception? inner = null) : Exception(message, inner);

public enum ProcessOutcome { Succeeded, DeadLettered }

public static class DeadLetter
{
    public static string TopicFor(string topic) => topic + ".dlq";
}

/// <summary>
/// Runs a handler with exponential-backoff retries. When retries are exhausted, or the message is poison,
/// it is copied to "{topic}.dlq" with diagnostic headers so the partition is never blocked.
/// If the dead-letter publish itself fails the exception propagates: the caller must NOT commit the offset.
/// </summary>
public sealed class MessageProcessor(
    IMessagePublisher deadLetters,
    RetryOptions options,
    ILogger logger,
    Func<TimeSpan, CancellationToken, Task>? delay = null)
{
    private readonly Func<TimeSpan, CancellationToken, Task> _delay = delay ?? Task.Delay;

    public async Task<ProcessOutcome> ProcessAsync(MessageContext message, Func<CancellationToken, Task> handler, CancellationToken ct)
    {
        var attempt = 0;
        Exception last;

        while (true)
        {
            attempt++;
            try
            {
                await handler(ct);
                return ProcessOutcome.Succeeded;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (ex is PoisonMessageException or JsonException)
            {
                last = ex;
                logger.LogError(ex, "Poison message {Topic}[{Partition}]@{Offset}; dead-lettering", message.Topic, message.Partition, message.Offset);
                break;
            }
            catch (Exception ex)
            {
                last = ex;
                if (attempt >= options.MaxAttempts)
                {
                    logger.LogError(ex, "Giving up on {Topic}[{Partition}]@{Offset} after {Attempts} attempts", message.Topic, message.Partition, message.Offset, attempt);
                    break;
                }
                var wait = options.Delay * Math.Pow(2, attempt - 1);
                logger.LogWarning(ex, "Attempt {Attempt} failed for {Topic}@{Offset}; retrying in {Wait}", attempt, message.Topic, message.Offset, wait);
                await _delay(wait, ct);
            }
        }

        var headers = new Dictionary<string, string>
        {
            [DeadLetterHeaders.Error] = $"{last.GetType().Name}: {last.Message}",
            [DeadLetterHeaders.Attempts] = attempt.ToString(),
            [DeadLetterHeaders.SourceTopic] = message.Topic,
            [DeadLetterHeaders.SourcePartition] = message.Partition.ToString(),
            [DeadLetterHeaders.SourceOffset] = message.Offset.ToString(),
        };
        await deadLetters.PublishAsync(DeadLetter.TopicFor(message.Topic), message.Key, message.Value, headers, ct);
        return ProcessOutcome.DeadLettered;
    }
}
