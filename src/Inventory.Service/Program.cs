using OrderFlow.Inventory;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();
builder.Services.AddSingleton<StockStore>();
builder.Services.AddHostedService<OrderCreatedConsumer>();

var app = builder.Build();

app.MapGrpcService<InventoryGrpcService>();
app.MapGet("/", () => "Inventory gRPC service. Use a gRPC client.");

app.Run();
