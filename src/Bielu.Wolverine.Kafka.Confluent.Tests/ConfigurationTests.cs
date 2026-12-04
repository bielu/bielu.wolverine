using Wolverine;
using Wolverine.Configuration;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

public sealed class ConfigurationTests
{
    [Fact]
    public void UseConfluentKafka_ShouldPointEveryClientAtTheBroker()
    {
        var options = new WolverineOptions();

        options.UseConfluentKafka("broker:9092");

        var transport = options.Transports.GetOrCreate<ConfluentKafkaTransport>();
        transport.ProducerConfig[ConfluentKafkaConfigKeys.BootstrapServers].ShouldBe("broker:9092");
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.BootstrapServers].ShouldBe("broker:9092");
        transport.AdminConfig[ConfluentKafkaConfigKeys.BootstrapServers].ShouldBe("broker:9092");
    }

    [Fact]
    public void ListenerConsumerConfig_ShouldLayerTopicSettingsOverTheTransport()
    {
        var transport = new ConfluentKafkaTransport();
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.GroupId] = "shared";
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.AutoOffsetReset] = "latest";
        var topic = transport.Topic("orders");
        topic.ConsumerConfig[ConfluentKafkaConfigKeys.GroupId] = "orders-only";

        var config = topic.BuildConsumerConfig();

        config[ConfluentKafkaConfigKeys.GroupId].ShouldBe("orders-only");
        config[ConfluentKafkaConfigKeys.AutoOffsetReset].ShouldBe("latest");
    }

    [Fact]
    public void ListenerConsumerConfig_ShouldAlwaysUseTheConsumerProtocolAndManualCommits()
    {
        var transport = new ConfluentKafkaTransport();
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.GroupProtocol] = "classic";
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.EnableAutoCommit] = true;

        var config = transport.Topic("orders").BuildConsumerConfig();

        config[ConfluentKafkaConfigKeys.GroupProtocol].ShouldBe("consumer");
        config[ConfluentKafkaConfigKeys.EnableAutoCommit].ShouldBe(false);
    }

    [Fact]
    public void TopicUri_ShouldRoundTripToTheTopicName()
    {
        var transport = new ConfluentKafkaTransport();
        var topic = new ConfluentKafkaTopic(transport, "orders.placed", EndpointRole.Application);

        topic.Uri.ToString().ShouldBe("kafka-confluent://topic/orders.placed");
        ConfluentKafkaTopic.TopicNameForUri(topic.Uri).ShouldBe("orders.placed");
    }
}
