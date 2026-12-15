using Confluent.Kafka;
using OrderFlow.Contracts.Inventory;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;
using OrderFlow.Orders.Infrastructure;
using OrderFlow.Orders.Queries;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<IOrderStore, InMemoryOrderStore>();
builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
        Acks = Acks.All,
        EnableIdempotence = true,
    }).Build());
builder.Services.AddSingleton<IOrderEventPublisher, KafkaOrderEventPublisher>();
builder.Services.AddGrpcClient<InventoryService.InventoryServiceClient>(o =>
    o.Address = new Uri(builder.Configuration["Inventory:Url"] ?? "http://localhost:5002"));
builder.Services.AddSingleton<IInventoryClient, GrpcInventoryClient>();
builder.Services.AddScoped<CreateOrderHandler>();
builder.Services.AddScoped<OrderQueries>();
builder.Services.AddHealthChecks();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();
app.MapHealthChecks("/healthz");

app.MapPost("/orders", async (CreateOrderCommand cmd, CreateOrderHandler handler, CancellationToken ct) =>
{
    var result = await handler.HandleAsync(cmd, ct);
    return result.Success
        ? Results.Created($"/orders/{result.Order!.Id}", result.Order)
        : Results.Problem(result.Error, statusCode: result.StatusCode);
});
app.MapGet("/orders", (OrderQueries q) => q.List());
app.MapGet("/orders/{id:guid}", (Guid id, OrderQueries q) =>
    q.GetById(id) is { } order ? Results.Ok(order) : Results.NotFound());

app.Run();
