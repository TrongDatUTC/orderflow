using System.Text;
using Confluent.Kafka;

namespace OrderFlow.Messaging;

public sealed class KafkaMessagePublisher(IProducer<string, string> producer) : IMessagePublisher
{
    public async Task PublishAsync(string topic, string key, string value,
        IReadOnlyDictionary<string, string>? headers = null, CancellationToken ct = default)
    {
        var message = new Message<string, string> { Key = key, Value = value };
        if (headers is { Count: > 0 })
        {
            message.Headers = new Headers();
            foreach (var (name, val) in headers)
                message.Headers.Add(name, Encoding.UTF8.GetBytes(val));
        }
        await producer.ProduceAsync(topic, message, ct);
    }
}
