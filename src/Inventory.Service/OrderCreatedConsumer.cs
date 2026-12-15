using System.Text.Json;
using OrderFlow.Contracts;
using OrderFlow.Messaging;

namespace OrderFlow.Inventory;

public sealed class OrderCreatedConsumer(
    InventoryOrderHandler handler,
    IMessagePublisher publisher,
    IConfiguration config,
    ILoggerFactory loggers) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken ct)
    {
        var logger = loggers.CreateLogger<OrderCreatedConsumer>();
        var processor = new MessageProcessor(publisher, new RetryOptions(), logger);
        var kafka = KafkaDefaults.Consumer(config["Kafka:BootstrapServers"] ?? "localhost:9092", "inventory");

        return KafkaConsumerRunner.RunAsync(kafka, OrderCreated.Topic, processor, async (message, token) =>
        {
            var evt = JsonSerializer.Deserialize<OrderCreated>(message.Value)
                      ?? throw new PoisonMessageException("empty OrderCreated");
            await handler.HandleAsync(evt, token);
        }, logger, ct);
    }
}
