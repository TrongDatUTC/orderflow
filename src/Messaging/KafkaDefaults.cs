using Confluent.Kafka;

namespace OrderFlow.Messaging;

public static class KafkaDefaults
{
    /// <summary>Durable producer: all in-sync replicas must ack, retries cannot duplicate or reorder.</summary>
    public static ProducerConfig Producer(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        Acks = Acks.All,
        EnableIdempotence = true,
        // Fail within seconds (not the 5 minute default) so callers can fall back, e.g. the outbox keeps the row.
        MessageTimeoutMs = 10_000,
    };

    /// <summary>Manual commits: an offset is committed only after the message was handled or dead-lettered.</summary>
    public static ConsumerConfig Consumer(string bootstrapServers, string groupId) => new()
    {
        BootstrapServers = bootstrapServers,
        GroupId = groupId,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false,
        AllowAutoCreateTopics = true,
    };
}
