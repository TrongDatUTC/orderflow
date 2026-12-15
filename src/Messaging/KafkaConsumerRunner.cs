using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace OrderFlow.Messaging;

/// <summary>
/// At-least-once consume loop. The offset is committed only after the processor reports success or a
/// successful dead-letter. On any other failure the consumer seeks back so the message is redelivered.
/// </summary>
public static class KafkaConsumerRunner
{
    public static Task RunAsync(ConsumerConfig config, string topic, MessageProcessor processor,
        Func<MessageContext, CancellationToken, Task> handler, ILogger logger, CancellationToken ct) =>
        Task.Run(async () =>
        {
            using var consumer = new ConsumerBuilder<string, string>(config).Build();
            consumer.Subscribe(topic);
            logger.LogInformation("Subscribed to {Topic} as group {Group}", topic, config.GroupId);

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string>? record;
                    try
                    {
                        record = consumer.Consume(ct);
                    }
                    catch (ConsumeException ex)
                    {
                        logger.LogWarning(ex, "Consume error: {Reason}", ex.Error.Reason);
                        await Task.Delay(TimeSpan.FromSeconds(1), ct);
                        continue;
                    }
                    if (record?.Message is null) continue;

                    var context = new MessageContext(record.Topic, record.Message.Key ?? "", record.Message.Value,
                        record.Partition.Value, record.Offset.Value);
                    try
                    {
                        await processor.ProcessAsync(context, c => handler(context, c), ct);
                        consumer.Commit(record);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        // Could not process and could not dead-letter (e.g. broker down): do not commit, replay.
                        logger.LogError(ex, "Unhandled failure at {Topic}@{Offset}; will redeliver", record.Topic, record.Offset.Value);
                        consumer.Seek(record.TopicPartitionOffset);
                        await Task.Delay(TimeSpan.FromSeconds(2), ct);
                    }
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                consumer.Close();
            }
        }, CancellationToken.None);
}
