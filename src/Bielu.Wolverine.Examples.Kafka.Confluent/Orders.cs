using System.Collections.Concurrent;

namespace Bielu.Wolverine.Examples.Kafka.Confluent;

public sealed record PlaceOrder(string Customer, decimal Total);

public sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);

public sealed record OrderShipped(Guid OrderId, string Customer, DateTimeOffset ShippedAt);

public sealed class ShippedOrders
{
    private readonly ConcurrentDictionary<Guid, OrderShipped> _orders = new();

    public void Add(OrderShipped order)
    {
        ArgumentNullException.ThrowIfNull(order);
        _orders[order.OrderId] = order;
    }

    public bool TryGet(Guid orderId, out OrderShipped? order) => _orders.TryGetValue(orderId, out order);
}

public static class OrderPlacedHandler
{
    public static OrderShipped Handle(OrderPlaced order, ILogger<OrderPlaced> logger)
    {
        ArgumentNullException.ThrowIfNull(order);

        logger.LogInformation("Shipping order {OrderId} for {Customer}", order.OrderId, order.Customer);
        return new OrderShipped(order.OrderId, order.Customer, DateTimeOffset.UtcNow);
    }
}

public static class OrderShippedHandler
{
    public static void Handle(OrderShipped order, ShippedOrders shipped)
    {
        ArgumentNullException.ThrowIfNull(shipped);
        shipped.Add(order);
    }
}
