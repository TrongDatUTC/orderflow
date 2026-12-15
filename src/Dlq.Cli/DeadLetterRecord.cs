using OrderFlow.Messaging;

namespace OrderFlow.Dlq;

public sealed record DeadLetterRecord(
    string Topic, int Partition, long Offset, string Key, string Value,
    IReadOnlyDictionary<string, string> Headers)
{
    public string? SourceTopic => Headers.GetValueOrDefault(DeadLetterHeaders.SourceTopic);
    public string Error => Headers.GetValueOrDefault(DeadLetterHeaders.Error) ?? "";
    public int Attempts => int.TryParse(Headers.GetValueOrDefault(DeadLetterHeaders.Attempts), out var n) ? n : 0;
    public string Location => $"{Topic}[{Partition}]@{Offset}";
}

/// <summary>Reads every record currently stored in a dead-letter topic. Never commits or modifies anything.</summary>
public interface IDeadLetterSource
{
    IAsyncEnumerable<DeadLetterRecord> ReadAllAsync(string dlqTopic, CancellationToken ct);
}
