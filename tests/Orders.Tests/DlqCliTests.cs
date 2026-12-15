using System.Runtime.CompilerServices;
using OrderFlow.Dlq;
using OrderFlow.Messaging;

namespace Orders.Tests;

public class DlqCliTests
{
    private const string Dlq = "orders.created.dlq";

    private sealed class FakeSource(params DeadLetterRecord[] records) : IDeadLetterSource
    {
        public async IAsyncEnumerable<DeadLetterRecord> ReadAllAsync(string dlqTopic, [EnumeratorCancellation] CancellationToken ct)
        {
            foreach (var r in records.Where(r => r.Topic == dlqTopic))
            {
                await Task.Yield();
                yield return r;
            }
        }
    }

    private static DeadLetterRecord Record(int partition, long offset, string key, string error, string? source = "orders.created", string value = "{\"n\":1}")
    {
        var headers = new Dictionary<string, string>
        {
            [DeadLetterHeaders.Error] = error,
            [DeadLetterHeaders.Attempts] = "3",
        };
        if (source is not null) headers[DeadLetterHeaders.SourceTopic] = source;
        return new DeadLetterRecord(Dlq, partition, offset, key, value, headers);
    }

    private static async Task<(int Code, string Output, FakePublisher Pub)> Run(DeadLetterRecord[] records, params string[] args)
    {
        var pub = new FakePublisher();
        var writer = new StringWriter();
        var code = await new DlqCommands(new FakeSource(records), pub, writer).RunAsync(CliArgs.Parse(args), default);
        return (code, writer.ToString(), pub);
    }

    private static readonly DeadLetterRecord[] Sample =
    [
        Record(0, 0, "a", "TimeoutException: db timeout"),
        Record(0, 1, "b", "JsonException: bad payload"),
        Record(1, 0, "c", "TimeoutException: db timeout"),
    ];

    // ---- arguments ----

    [Fact]
    public void Parser_separates_command_positionals_options_and_flags()
    {
        var a = CliArgs.Parse(["replay", "t.dlq", "--all", "--error", "timeout", "--execute", "--limit", "5"]);

        Assert.Equal("replay", a.Command);
        Assert.Equal(["t.dlq"], a.Positional);
        Assert.True(a.Has("all"));
        Assert.True(a.Has("execute"));
        Assert.Equal("timeout", a.Get("error"));
        Assert.Equal(5, a.GetInt("limit"));
    }

    // ---- list / show ----

    [Fact]
    public async Task List_prints_every_record_and_a_count()
    {
        var (code, output, _) = await Run(Sample, "list", Dlq);

        Assert.Equal(0, code);
        Assert.Contains("3 record(s)", output);
        Assert.Contains("JsonException: bad payload", output);
    }

    [Fact]
    public async Task List_can_filter_by_error_text_case_insensitively()
    {
        var (_, output, _) = await Run(Sample, "list", Dlq, "--error", "TIMEOUT");

        Assert.Contains("2 record(s)", output);
        Assert.DoesNotContain("bad payload", output);
    }

    [Fact]
    public async Task Show_prints_headers_and_value_of_one_record()
    {
        var (code, output, _) = await Run(Sample, "show", Dlq, "--partition", "0", "--offset", "1");

        Assert.Equal(0, code);
        Assert.Contains("dlq-error = JsonException: bad payload", output);
        Assert.Contains("{\"n\":1}", output);
    }

    [Fact]
    public async Task Show_returns_1_when_the_record_does_not_exist()
    {
        var (code, output, _) = await Run(Sample, "show", Dlq, "--partition", "0", "--offset", "99");

        Assert.Equal(1, code);
        Assert.Contains("No record", output);
    }

    // ---- replay ----

    [Fact]
    public async Task Replay_is_a_dry_run_unless_execute_is_given()
    {
        var (code, output, pub) = await Run(Sample, "replay", Dlq, "--all");

        Assert.Equal(0, code);
        Assert.Empty(pub.Sent);
        Assert.Contains("DRY RUN", output);
        Assert.Contains("would replay 3", output);
    }

    [Fact]
    public async Task Replay_execute_republishes_to_the_original_topic_keeping_key_and_value()
    {
        var (code, _, pub) = await Run(Sample, "replay", Dlq, "--all", "--execute");

        Assert.Equal(0, code);
        Assert.Equal(3, pub.Sent.Count);
        var first = pub.Sent[0];
        Assert.Equal("orders.created", first.Topic);
        Assert.Equal("a", first.Key);
        Assert.Equal("{\"n\":1}", first.Value);
        Assert.Equal($"{Dlq}[0]@0", first.Headers![DeadLetterHeaders.ReplayedFrom]);
        // the old failure diagnostics must not leak into the replayed message
        Assert.DoesNotContain(DeadLetterHeaders.Error, first.Headers.Keys);
    }

    [Fact]
    public async Task Replay_can_target_a_single_record_by_partition_and_offset()
    {
        var (_, _, pub) = await Run(Sample, "replay", Dlq, "--partition", "1", "--offset", "0", "--execute");

        var sent = Assert.Single(pub.Sent);
        Assert.Equal("c", sent.Key);
    }

    [Fact]
    public async Task Replay_can_select_by_error_and_limit()
    {
        var (_, _, pub) = await Run(Sample, "replay", Dlq, "--all", "--error", "timeout", "--limit", "1", "--execute");

        var sent = Assert.Single(pub.Sent);
        Assert.Equal("a", sent.Key);
    }

    [Fact]
    public async Task Replay_to_topic_overrides_the_destination()
    {
        var (_, _, pub) = await Run(Sample, "replay", Dlq, "--all", "--to-topic", "orders.retry", "--execute");

        Assert.All(pub.Sent, m => Assert.Equal("orders.retry", m.Topic));
    }

    [Fact]
    public async Task Replay_skips_records_without_a_known_destination()
    {
        var records = new[] { Record(0, 0, "x", "boom", source: null) };

        var (code, output, pub) = await Run(records, "replay", Dlq, "--all", "--execute");

        Assert.Equal(0, code);
        Assert.Empty(pub.Sent);
        Assert.Contains("skipped 1", output);
    }

    [Fact]
    public async Task Replay_stops_at_the_first_failed_publish_and_returns_1()
    {
        var pub = new FakePublisher { BrokerDown = true };
        var writer = new StringWriter();

        var code = await new DlqCommands(new FakeSource(Sample), pub, writer)
            .RunAsync(CliArgs.Parse(["replay", Dlq, "--all", "--execute"]), default);

        Assert.Equal(1, code);
        Assert.Contains("failed 1", writer.ToString());
        Assert.Contains("replayed 0", writer.ToString());
    }

    // ---- usage errors ----

    [Theory]
    [InlineData("replay", "orders.created.dlq")]          // no selector
    [InlineData("show", "orders.created.dlq")]            // no partition/offset
    [InlineData("explode", "orders.created.dlq")]         // unknown command
    [InlineData("list")]                                  // no topic
    public async Task Bad_usage_returns_2_and_publishes_nothing(params string[] args)
    {
        var (code, output, pub) = await Run(Sample, args);

        Assert.Equal(2, code);
        Assert.Contains("Usage:", output);
        Assert.Empty(pub.Sent);
    }
}
