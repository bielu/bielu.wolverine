using System.Collections.Concurrent;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

public sealed record OrderPlaced(Guid OrderId, string Customer);

public static class OrderPlacedHandler
{
    public static ConcurrentBag<Guid> Handled { get; } = [];

    public static void Handle(OrderPlaced message)
    {
        ArgumentNullException.ThrowIfNull(message);
        Handled.Add(message.OrderId);
    }
}
