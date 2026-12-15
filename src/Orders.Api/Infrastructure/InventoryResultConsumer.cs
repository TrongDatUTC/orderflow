using System.Text.Json;
using OrderFlow.Contracts;
using OrderFlow.Messaging;
using OrderFlow.Orders.Commands;

namespace OrderFlow.Orders.Infrastructure;

/// <summary>Consumes Inventory's decision and confirms or rejects the order (saga step).</summary>
public sealed class InventoryResultConsumer(
    IServiceScopeFactory scopes,
    IMessagePublisher publisher,
    IConfiguration config,
    ILoggerFactory loggers) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken ct)
    {
        var logger = loggers.CreateLogger<InventoryResultConsumer>();
        var processor = new MessageProcessor(publisher, new RetryOptions(), logger);
        var kafka = KafkaDefaults.Consumer(config["Kafka:BootstrapServers"] ?? "localhost:9092", "orders");

        return KafkaConsumerRunner.RunAsync(kafka, InventoryResult.Topic, processor, async (message, token) =>
        {
            var result = JsonSerializer.Deserialize<InventoryResult>(message.Value)
                         ?? throw new PoisonMessageException("empty InventoryResult");
            using var scope = scopes.CreateScope();
            await scope.ServiceProvider.GetRequiredService<ApplyInventoryResultHandler>().HandleAsync(result, token);
        }, logger, ct);
    }
}
