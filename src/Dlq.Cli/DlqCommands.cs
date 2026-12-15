using OrderFlow.Messaging;

namespace OrderFlow.Dlq;

public sealed class DlqCommands(IDeadLetterSource source, IMessagePublisher publisher, TextWriter output)
{
    public const string Usage = """
        orderflow-dlq: inspect and replay Kafka dead-letter topics

        Usage:
          orderflow-dlq list   <dlq-topic> [--error TEXT]
          orderflow-dlq show   <dlq-topic> --partition P --offset N
          orderflow-dlq replay <dlq-topic> (--all | --partition P --offset N) [--error TEXT] [--limit N]
                                           [--to-topic TOPIC] [--execute]

        Options:
          --bootstrap HOST:PORT  Kafka brokers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9092)
          --error TEXT           only records whose error contains TEXT (case-insensitive)
          --to-topic TOPIC       publish here instead of the original topic
          --execute              actually publish. Without it, replay is a DRY RUN and sends nothing

        Notes:
          Replay never deletes from the dead-letter topic (Kafka cannot). Replaying twice publishes twice,
          which is only safe when the consumer is idempotent.
        """;

    public async Task<int> RunAsync(CliArgs args, CancellationToken ct)
    {
        if (args.Command is "" or "help" || args.Has("help")) { output.WriteLine(Usage); return 0; }
        if (args.Positional.Count < 1) return UsageError("missing <dlq-topic>");

        var topic = args.Positional[0];
        return args.Command switch
        {
            "list" => await ListAsync(topic, args, ct),
            "show" => await ShowAsync(topic, args, ct),
            "replay" => await ReplayAsync(topic, args, ct),
            _ => UsageError($"unknown command '{args.Command}'"),
        };
    }

    private int UsageError(string message)
    {
        output.WriteLine($"error: {message}");
        output.WriteLine();
        output.WriteLine(Usage);
        return 2;
    }

    private static bool MatchesError(DeadLetterRecord r, string? filter) =>
        string.IsNullOrEmpty(filter) || r.Error.Contains(filter, StringComparison.OrdinalIgnoreCase);

    private static string Truncate(string text, int max) => text.Length <= max ? text : text[..(max - 1)] + "…";

    private async Task<int> ListAsync(string topic, CliArgs args, CancellationToken ct)
    {
        var filter = args.Get("error");
        var count = 0;
        output.WriteLine($"{"PART",-5} {"OFFSET",-8} {"SOURCE",-18} {"TRIES",-5} {"KEY",-38} ERROR");
        await foreach (var r in source.ReadAllAsync(topic, ct))
        {
            if (!MatchesError(r, filter)) continue;
            count++;
            output.WriteLine($"{r.Partition,-5} {r.Offset,-8} {Truncate(r.SourceTopic ?? "?", 18),-18} {r.Attempts,-5} {Truncate(r.Key, 38),-38} {Truncate(r.Error, 70)}");
        }
        output.WriteLine($"{count} record(s) in {topic}");
        return 0;
    }

    private async Task<int> ShowAsync(string topic, CliArgs args, CancellationToken ct)
    {
        if (args.GetInt("partition") is not { } partition || args.GetLong("offset") is not { } offset)
            return UsageError("show needs --partition and --offset");

        await foreach (var r in source.ReadAllAsync(topic, ct))
        {
            if (r.Partition != partition || r.Offset != offset) continue;
            output.WriteLine($"Location : {r.Location}");
            output.WriteLine($"Key      : {r.Key}");
            foreach (var (name, value) in r.Headers.OrderBy(h => h.Key))
                output.WriteLine($"Header   : {name} = {value}");
            output.WriteLine("Value    :");
            output.WriteLine(r.Value);
            return 0;
        }
        output.WriteLine($"No record at {topic}[{partition}]@{offset}");
        return 1;
    }

    private async Task<int> ReplayAsync(string topic, CliArgs args, CancellationToken ct)
    {
        var all = args.Has("all");
        var partition = args.GetInt("partition");
        var offset = args.GetLong("offset");
        if (!all && (partition is null || offset is null))
            return UsageError("replay needs --all, or both --partition and --offset");

        var execute = args.Has("execute");
        var filter = args.Get("error");
        var overrideTopic = args.Get("to-topic");
        var limit = args.GetInt("limit") ?? int.MaxValue;

        int replayed = 0, skipped = 0, failed = 0;
        output.WriteLine(execute ? $"Replaying from {topic}" : $"DRY RUN (nothing is sent; add --execute to publish) for {topic}");

        await foreach (var r in source.ReadAllAsync(topic, ct))
        {
            if (!all && (r.Partition != partition || r.Offset != offset)) continue;
            if (!MatchesError(r, filter)) continue;
            if (replayed >= limit) break;

            var target = overrideTopic ?? r.SourceTopic;
            if (string.IsNullOrEmpty(target))
            {
                skipped++;
                output.WriteLine($"  skip   {r.Location}: no {DeadLetterHeaders.SourceTopic} header and no --to-topic");
                continue;
            }

            if (!execute)
            {
                replayed++;
                output.WriteLine($"  would  {r.Location} -> {target} (key {r.Key})");
                continue;
            }

            try
            {
                var headers = new Dictionary<string, string> { [DeadLetterHeaders.ReplayedFrom] = r.Location };
                await publisher.PublishAsync(target, r.Key, r.Value, headers, ct);
                replayed++;
                output.WriteLine($"  sent   {r.Location} -> {target}");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                output.WriteLine($"  FAILED {r.Location} -> {target}: {ex.Message}");
                break; // stop at the first failure so order is preserved and nothing is skipped silently
            }
        }

        var verb = execute ? "replayed" : "would replay";
        output.WriteLine($"{verb} {replayed}, skipped {skipped}, failed {failed}");
        return failed > 0 ? 1 : 0;
    }
}
