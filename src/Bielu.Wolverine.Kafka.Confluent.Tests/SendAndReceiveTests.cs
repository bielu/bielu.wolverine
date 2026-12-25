using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Tracking;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

[Collection(KafkaCollection.Name)]
public sealed class SendAndReceiveTests(KafkaFixture kafka)
{
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task InlineSenderAndListener_ShouldDeliverTheMessage()
    {
        var topic = KafkaFixture.UniqueTopic("inline");
        using var host = await kafka.StartHostAsync(opts =>
        {
            opts.Discovery.IncludeType(typeof(OrderPlacedHandler));
            opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic(topic).SendInline();
            opts.ListenToConfluentKafkaTopic(topic).ProcessInline();
        });

        var message = new OrderPlaced(Guid.NewGuid(), "inline");
        var session = await host.TrackActivity().IncludeExternalTransports().Timeout(_timeout)
            .PublishMessageAndWaitAsync(message);

        session.Received.SingleMessage<OrderPlaced>().ShouldBe(message);
        await host.StopAsync();
    }

    [Fact]
    public async Task BatchedSenderAndBufferedListener_ShouldDeliverEveryMessageWithItsHeaders()
    {
        var topic = KafkaFixture.UniqueTopic("buffered");
        using var host = await kafka.StartHostAsync(opts =>
        {
            opts.Discovery.IncludeType(typeof(OrderPlacedHandler));
            opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic(topic).Partitions(3);
            opts.ListenToConfluentKafkaTopic(topic).BufferedInMemory();
        });

        var message = new OrderPlaced(Guid.NewGuid(), "buffered");
        var session = await host.TrackActivity().IncludeExternalTransports().Timeout(_timeout)
            .ExecuteAndWaitAsync(context => context.PublishAsync(message,
                new DeliveryOptions { PartitionKey = "customer-1" }.WithHeader("tenant-region", "eu-west")).AsTask());

        var received = session.Received.SingleEnvelope<OrderPlaced>();
        received.Message.ShouldBe(message);
        received.Headers["tenant-region"].ShouldBe("eu-west");
        received.PartitionKey.ShouldBe("customer-1");
        await host.StopAsync();
    }

    [Fact]
    public async Task RestartedListener_ShouldNotRedeliverCommittedRecords()
    {
        var topic = KafkaFixture.UniqueTopic("commit");
        var group = $"commit-{Guid.NewGuid():N}";
        void configure(WolverineOptions opts)
        {
            opts.Discovery.IncludeType(typeof(OrderPlacedHandler));
            opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic(topic).SendInline();
            opts.ListenToConfluentKafkaTopic(topic).ProcessInline();
        }

        var first = new OrderPlaced(Guid.NewGuid(), "first");
        using (var host = await kafka.StartHostAsync(configure, group))
        {
            await host.TrackActivity().IncludeExternalTransports().Timeout(_timeout)
                .PublishMessageAndWaitAsync(first);
            await host.StopAsync();
        }

        var second = new OrderPlaced(Guid.NewGuid(), "second");
        using (var host = await kafka.StartHostAsync(configure, group))
        {
            var session = await host.TrackActivity().IncludeExternalTransports().Timeout(_timeout)
                .PublishMessageAndWaitAsync(second);

            session.Received.MessagesOf<OrderPlaced>().ShouldBe([second]);
            await host.StopAsync();
        }
    }
}
