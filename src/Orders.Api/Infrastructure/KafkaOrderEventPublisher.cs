using System.Text.Json;
using Confluent.Kafka;
using OrderFlow.Contracts;

namespace OrderFlow.Orders.Infrastructure;

public sealed class KafkaOrderEventPublisher(IProducer<string, string> producer) : IOrderEventPublisher
{
    public async Task PublishAsync(OrderCreated evt, CancellationToken ct)
    {
        // Keyed by order id: all events of one order land on the same partition, in order.
        await producer.ProduceAsync(
            OrderCreated.Topic,
            new Message<string, string> { Key = evt.OrderId.ToString(), Value = JsonSerializer.Serialize(evt) },
            ct);
    }
}
