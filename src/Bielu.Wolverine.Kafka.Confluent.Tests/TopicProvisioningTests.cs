using Microsoft.Extensions.Logging.Abstractions;
using Wolverine.Configuration;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

[Collection(KafkaCollection.Name)]
public sealed class TopicProvisioningTests(KafkaFixture kafka)
{
    [Fact]
    public async Task SetupAndTeardown_ShouldCreateThenDeleteTheTopic()
    {
        await using var transport = new ConfluentKafkaTransport();
        transport.AdminConfig[ConfluentKafkaConfigKeys.BootstrapServers] = kafka.BootstrapServers;
        var topic = transport.Topic(KafkaFixture.UniqueTopic("provisioned"));
        topic.NumberOfPartitions = 2;

        (await topic.CheckAsync()).ShouldBeFalse();

        await topic.SetupAsync(NullLogger.Instance);
        (await topic.CheckAsync()).ShouldBeTrue();

        // Setting up an existing topic is not an error
        await topic.SetupAsync(NullLogger.Instance);

        await topic.TeardownAsync(NullLogger.Instance);
        (await topic.CheckAsync()).ShouldBeFalse();
    }

    [Fact]
    public async Task ExternallyOwnedTopic_ShouldNeverBeCreated()
    {
        await using var transport = new ConfluentKafkaTransport();
        transport.AdminConfig[ConfluentKafkaConfigKeys.BootstrapServers] = kafka.BootstrapServers;
        var topic = new ConfluentKafkaTopic(transport, KafkaFixture.UniqueTopic("external"), EndpointRole.Application)
        {
            IsExternallyOwned = true
        };

        await topic.SetupAsync(NullLogger.Instance);

        (await topic.CheckAsync()).ShouldBeFalse();
    }
}
