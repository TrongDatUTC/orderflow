using System.Text.Json;
using Confluent.Kafka;
using OrderFlow.Contracts;

namespace OrderFlow.Inventory;

/// <summary>Consumes OrderCreated events and reserves stock. Commits offsets only after processing.</summary>
public sealed class OrderCreatedConsumer(
    StockStore stock,
    IConfiguration config,
    ILogger<OrderCreatedConsumer> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => Run(stoppingToken), stoppingToken);

    private void Run(CancellationToken ct)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = config["Kafka:BootstrapServers"] ?? "localhost:9092",
            GroupId = "inventory",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            AllowAutoCreateTopics = true,
        };
        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(OrderCreated.Topic);
        logger.LogInformation("Subscribed to {Topic}", OrderCreated.Topic);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var record = consumer.Consume(ct);
                if (record?.Message is null) continue;

                var evt = JsonSerializer.Deserialize<OrderCreated>(record.Message.Value);
                if (evt is not null)
                {
                    var applied = stock.Reserve(evt.OrderId, evt.Sku, evt.Quantity);
                    logger.LogInformation("Order {OrderId}: {Qty} x {Sku} {Result}; on hand now {OnHand}",
                        evt.OrderId, evt.Quantity, evt.Sku, applied ? "reserved" : "duplicate, ignored", stock.OnHand(evt.Sku));
                }
                consumer.Commit(record);
            }
            catch (OperationCanceledException) { break; }
            catch (ConsumeException ex)
            {
                logger.LogWarning(ex, "Consume error: {Reason}", ex.Error.Reason);
            }
            catch (JsonException ex)
            {
                logger.LogError(ex, "Skipping malformed message");
            }
        }
        consumer.Close();
    }
}
