using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using OrderFlow.Contracts.Inventory;
using OrderFlow.Messaging;
using OrderFlow.Orders;
using OrderFlow.Orders.Commands;
using OrderFlow.Orders.Infrastructure;
using OrderFlow.Orders.Queries;

var builder = WebApplication.CreateBuilder(args);
var bootstrap = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddDbContext<OrdersDbContext>(o => o.UseNpgsql(
    builder.Configuration.GetConnectionString("Orders")
    ?? "Host=localhost;Database=orders;Username=postgres;Password=postgres"));

builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(KafkaDefaults.Producer(bootstrap)).Build());
builder.Services.AddSingleton<IMessagePublisher, KafkaMessagePublisher>();

builder.Services.AddGrpcClient<InventoryService.InventoryServiceClient>(o =>
    o.Address = new Uri(builder.Configuration["Inventory:Url"] ?? "http://localhost:5002"));
builder.Services.AddSingleton<IInventoryClient, GrpcInventoryClient>();

builder.Services.AddScoped<CreateOrderHandler>();
builder.Services.AddScoped<ApplyInventoryResultHandler>();
builder.Services.AddScoped<OrderQueries>();
builder.Services.AddScoped<OutboxDispatcher>();
builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddHostedService<InventoryResultConsumer>();
builder.Services.AddHealthChecks();

var app = builder.Build();

// Demo only: create the schema on startup. Use EF Core migrations in a real deployment.
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
    for (var attempt = 1; ; attempt++)
    {
        try { db.Database.EnsureCreated(); break; }
        catch when (attempt < 10) { Thread.Sleep(2000); }
    }
}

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
app.MapGet("/orders", async (OrderQueries q, CancellationToken ct) => await q.ListAsync(ct));
app.MapGet("/orders/{id:guid}", async (Guid id, OrderQueries q, CancellationToken ct) =>
    await q.GetByIdAsync(id, ct) is { } order ? Results.Ok(order) : Results.NotFound());

app.Run();
