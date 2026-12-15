using Confluent.Kafka;
using OrderFlow.Dlq;
using OrderFlow.Messaging;

var parsed = CliArgs.Parse(args);
var bootstrap = parsed.Get("bootstrap")
                ?? Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS")
                ?? "localhost:9092";

using var producer = new ProducerBuilder<string, string>(KafkaDefaults.Producer(bootstrap)).Build();
var commands = new DlqCommands(new KafkaDeadLetterSource(bootstrap), new KafkaMessagePublisher(producer), Console.Out);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

try
{
    return await commands.RunAsync(parsed, cts.Token);
}
catch (OperationCanceledException)
{
    Console.Error.WriteLine("cancelled");
    return 130;
}
catch (Exception ex) when (ex is KafkaException or InvalidOperationException)
{
    Console.Error.WriteLine($"error: {ex.Message}");
    return 1;
}
