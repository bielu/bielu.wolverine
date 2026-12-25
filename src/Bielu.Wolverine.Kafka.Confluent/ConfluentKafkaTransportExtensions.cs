using JasperFx.Core.Reflection;
using Wolverine;
using Wolverine.Configuration;

namespace Bielu.Wolverine.Kafka.Confluent;

public static class ConfluentKafkaTransportExtensions
{
    /// <summary>
    /// Connect Wolverine to Kafka through the Confluent.Kafka 4.4 client.
    /// </summary>
    public static ConfluentKafkaTransportExpression UseConfluentKafka(this WolverineOptions options,
        string bootstrapServers)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(bootstrapServers);

        var transport = options.ConfluentKafkaTransport();
        transport.ProducerConfig[ConfluentKafkaConfigKeys.BootstrapServers] = bootstrapServers;
        transport.ConsumerConfig[ConfluentKafkaConfigKeys.BootstrapServers] = bootstrapServers;
        transport.AdminConfig[ConfluentKafkaConfigKeys.BootstrapServers] = bootstrapServers;

        return new ConfluentKafkaTransportExpression(transport, options);
    }

    /// <summary>
    /// Listen for messages on a Kafka topic.
    /// </summary>
    public static ConfluentKafkaListenerConfiguration ListenToConfluentKafkaTopic(this WolverineOptions options,
        string topicName)
    {
        ArgumentNullException.ThrowIfNull(options);

        var topic = options.ConfluentKafkaTransport().Topic(topicName);
        topic.IsListener = true;
        return new ConfluentKafkaListenerConfiguration(topic);
    }

    /// <summary>
    /// Publish messages to a Kafka topic.
    /// </summary>
    public static ConfluentKafkaSubscriberConfiguration ToConfluentKafkaTopic(this IPublishToExpression publishing,
        string topicName)
    {
        ArgumentNullException.ThrowIfNull(publishing);

        var transport = publishing.As<PublishingExpression>().Parent.ConfluentKafkaTransport();
        var topic = transport.Topic(topicName);

        // Registers the subscription rules for the topic
        publishing.To(topic.Uri);
        return new ConfluentKafkaSubscriberConfiguration(topic);
    }

    internal static ConfluentKafkaTransport ConfluentKafkaTransport(this WolverineOptions options) =>
        options.Transports.GetOrCreate<ConfluentKafkaTransport>();
}
