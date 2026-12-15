using System.Runtime.CompilerServices;
using System.Text;
using Confluent.Kafka;

namespace OrderFlow.Dlq;

/// <summary>
/// Snapshot read: records the high watermark of each partition first, then reads from the beginning up to
/// it. Uses a throw-away consumer group and never commits offsets, so it cannot disturb real consumers.
/// </summary>
public sealed class KafkaDeadLetterSource(string bootstrapServers) : IDeadLetterSource
{
    public async IAsyncEnumerable<DeadLetterRecord> ReadAllAsync(string dlqTopic, [EnumeratorCancellation] CancellationToken ct)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();
        var topicMetadata = admin.GetMetadata(dlqTopic, TimeSpan.FromSeconds(10)).Topics.Single();
        if (topicMetadata.Error.IsError)
            throw new InvalidOperationException($"Topic '{dlqTopic}' is not available: {topicMetadata.Error.Reason}");

        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "orderflow-dlq-cli-" + Guid.NewGuid(),
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AllowAutoCreateTopics = false,
        };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();

        var endOffsets = new Dictionary<int, long>();
        var assignments = new List<TopicPartitionOffset>();
        foreach (var partition in topicMetadata.Partitions)
        {
            var tp = new TopicPartition(dlqTopic, partition.PartitionId);
            var watermarks = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10));
            if (watermarks.High.Value <= watermarks.Low.Value) continue; // empty partition
            endOffsets[partition.PartitionId] = watermarks.High.Value;
            assignments.Add(new TopicPartitionOffset(tp, watermarks.Low));
        }
        if (assignments.Count == 0) yield break;

        consumer.Assign(assignments);
        while (endOffsets.Count > 0)
        {
            ct.ThrowIfCancellationRequested();
            var record = consumer.Consume(TimeSpan.FromSeconds(5));
            if (record?.Message is null) yield break; // nothing more arrives (e.g. trailing offsets were deleted)

            var headers = new Dictionary<string, string>();
            foreach (var h in record.Message.Headers)
                headers[h.Key] = Encoding.UTF8.GetString(h.GetValueBytes());

            yield return new DeadLetterRecord(record.Topic, record.Partition.Value, record.Offset.Value,
                record.Message.Key ?? "", record.Message.Value ?? "", headers);

            if (endOffsets.TryGetValue(record.Partition.Value, out var end) && record.Offset.Value + 1 >= end)
                endOffsets.Remove(record.Partition.Value);
        }
        await Task.CompletedTask;
    }
}
