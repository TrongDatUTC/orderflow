namespace OrderFlow.Messaging;

/// <summary>Header names written on every dead-lettered message. Shared with the replay CLI.</summary>
public static class DeadLetterHeaders
{
    public const string Error = "dlq-error";
    public const string Attempts = "dlq-attempts";
    public const string SourceTopic = "dlq-source-topic";
    public const string SourcePartition = "dlq-source-partition";
    public const string SourceOffset = "dlq-source-offset";

    /// <summary>Added by the replay CLI so a replayed message can be traced back to its dead-letter record.</summary>
    public const string ReplayedFrom = "replayed-from";
}
