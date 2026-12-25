using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Runtime.Routing;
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
    public async Task RequestReplyWithoutAListener_ShouldFailAtOnce()
    {
        var topic = KafkaFixture.UniqueTopic("request");
        using var host = await kafka.StartHostAsync(opts =>
            opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic(topic).SendInline());

        var request = host.MessageBus().InvokeAsync<string>(new OrderPlaced(Guid.NewGuid(), "request"),
            timeout: _timeout);

        var exception = await Should.ThrowAsync<InvalidOperationException>(() => request);
        exception.Message.ShouldContain("needs a reply endpoint");
        await host.StopAsync();
    }

    [Fact]
    public async Task ResourceSetupBeforeStart_ShouldAddTheTopicRoutingRuleOnce()
    {
        using var host = await kafka.StartHostAsync(_ => { });
        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<ConfluentKafkaTransport>();

        await transport.InitializeAsync(runtime);

        transport.Topic(ConfluentKafkaTransport.WolverineTopicsName).OutgoingRules.OfType<TopicRoutingRule>()
            .ShouldHaveSingleItem();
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
