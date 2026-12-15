namespace OrderFlow.Messaging;

/// <summary>Publishes one message and completes only when the broker has acknowledged it.</summary>
public interface IMessagePublisher
{
    Task PublishAsync(string topic, string key, string value,
        IReadOnlyDictionary<string, string>? headers = null, CancellationToken ct = default);
}
