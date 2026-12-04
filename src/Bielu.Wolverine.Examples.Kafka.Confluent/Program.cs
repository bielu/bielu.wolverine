using Bielu.Wolverine.Examples.Kafka.Confluent;
using Bielu.Wolverine.Examples.ServiceDefaults;
using Bielu.Wolverine.Kafka.Confluent;
using Wolverine;

var builder = WebApplication.CreateBuilder(args);
builder.AddServiceDefaults();

// Aspire passes the broker address as the "kafka" connection string
var bootstrapServers = builder.Configuration.GetConnectionString("kafka")
                       ?? throw new InvalidOperationException("Missing the 'kafka' connection string");

builder.Services.AddSingleton<ShippedOrders>();

builder.Host.UseWolverine(opts =>
{
    opts.UseConfluentKafka(bootstrapServers)
        .AutoProvision()
        .ConfigureConsumers(config => config[ConfluentKafkaConfigKeys.AutoOffsetReset] = "earliest");

    // OrderPlaced goes out to Kafka and comes back in to its handler, which ships the order and
    // publishes OrderShipped to a second topic
    opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic("orders.placed").Partitions(3);
    opts.ListenToConfluentKafkaTopic("orders.placed").BufferedInMemory();

    opts.PublishMessage<OrderShipped>().ToConfluentKafkaTopic("orders.shipped");
    opts.ListenToConfluentKafkaTopic("orders.shipped");
});

var app = builder.Build();
app.MapDefaultEndpoints();

app.MapPost("/orders", async (PlaceOrder request, IMessageBus bus) =>
{
    var order = new OrderPlaced(Guid.NewGuid(), request.Customer, request.Total);

    // The customer is the partition key, so one customer's orders keep their order
    await bus.PublishAsync(order, new DeliveryOptions { PartitionKey = request.Customer }).ConfigureAwait(false);
    return Results.Accepted($"/orders/{order.OrderId}", order);
});

app.MapGet("/orders/{orderId:guid}", (Guid orderId, ShippedOrders shipped) =>
    shipped.TryGet(orderId, out var order) ? Results.Ok(order) : Results.NotFound());

await app.RunAsync().ConfigureAwait(false);
