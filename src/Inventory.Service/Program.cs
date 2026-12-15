using Confluent.Kafka;
using OrderFlow.Inventory;
using OrderFlow.Messaging;

var builder = WebApplication.CreateBuilder(args);
var bootstrap = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

builder.Services.AddGrpc();
builder.Services.AddSingleton<StockStore>();
builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(KafkaDefaults.Producer(bootstrap)).Build());
builder.Services.AddSingleton<IMessagePublisher, KafkaMessagePublisher>();
builder.Services.AddSingleton<InventoryOrderHandler>();
builder.Services.AddHostedService<OrderCreatedConsumer>();

var app = builder.Build();

app.MapGrpcService<InventoryGrpcService>();
app.MapGet("/", () => "Inventory gRPC service. Use a gRPC client.");

app.Run();
