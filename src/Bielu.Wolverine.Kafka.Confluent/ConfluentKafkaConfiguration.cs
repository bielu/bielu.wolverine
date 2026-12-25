using Wolverine;
using Wolverine.Configuration;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent;

public class ConfluentKafkaTransportExpression(ConfluentKafkaTransport transport, WolverineOptions options)
    : BrokerExpression<ConfluentKafkaTransport, ConfluentKafkaTopic, ConfluentKafkaTopic,
        ConfluentKafkaListenerConfiguration, ConfluentKafkaSubscriberConfiguration,
        ConfluentKafkaTransportExpression>(transport, options)
{
    /// <summary>
    /// Change settings shared by producers, consumers and the admin client, such as security settings.
    /// </summary>
    public ConfluentKafkaTransportExpression ConfigureClient(Action<IDictionary<string, object?>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        configure(Transport.ProducerConfig);
        configure(Transport.ConsumerConfig);
        configure(Transport.AdminConfig);
        return this;
    }

    public ConfluentKafkaTransportExpression ConfigureProducers(Action<IDictionary<string, object?>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        configure(Transport.ProducerConfig);
        return this;
    }

    public ConfluentKafkaTransportExpression ConfigureConsumers(Action<IDictionary<string, object?>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        configure(Transport.ConsumerConfig);
        return this;
    }

    public ConfluentKafkaTransportExpression ConfigureAdmin(Action<IDictionary<string, object?>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        configure(Transport.AdminConfig);
        return this;
    }

    protected override ConfluentKafkaListenerConfiguration createListenerExpression(
        ConfluentKafkaTopic listenerEndpoint) => new(listenerEndpoint);

    protected override ConfluentKafkaSubscriberConfiguration createSubscriberExpression(
        ConfluentKafkaTopic subscriberEndpoint) => new(subscriberEndpoint);
}

public class ConfluentKafkaListenerConfiguration(ConfluentKafkaTopic endpoint)
    : InteroperableListenerConfiguration<ConfluentKafkaListenerConfiguration, ConfluentKafkaTopic,
        IConfluentKafkaEnvelopeMapper, ConfluentKafkaEnvelopeMapper>(endpoint)
{
    /// <summary>
    /// Consume this topic in its own consumer group instead of the transport's.
    /// </summary>
    public ConfluentKafkaListenerConfiguration ConsumerGroup(string groupId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);

        add(topic => topic.ConsumerConfig[ConfluentKafkaConfigKeys.GroupId] = groupId);
        return this;
    }

    /// <summary>
    /// Change consumer settings for this topic's listener only.
    /// </summary>
    public ConfluentKafkaListenerConfiguration ConfigureConsumer(Action<IDictionary<string, object?>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        add(topic => configure(topic.ConsumerConfig));
        return this;
    }

    public ConfluentKafkaListenerConfiguration Partitions(int numberOfPartitions, short? replicationFactor = null)
    {
        add(topic =>
        {
            topic.NumberOfPartitions = numberOfPartitions;
            topic.ReplicationFactor = replicationFactor ?? topic.ReplicationFactor;
        });
        return this;
    }
}

public class ConfluentKafkaSubscriberConfiguration(ConfluentKafkaTopic endpoint)
    : InteroperableSubscriberConfiguration<ConfluentKafkaSubscriberConfiguration, ConfluentKafkaTopic,
        IConfluentKafkaEnvelopeMapper, ConfluentKafkaEnvelopeMapper>(endpoint)
{
    public ConfluentKafkaSubscriberConfiguration Partitions(int numberOfPartitions, short? replicationFactor = null)
    {
        add(topic =>
        {
            topic.NumberOfPartitions = numberOfPartitions;
            topic.ReplicationFactor = replicationFactor ?? topic.ReplicationFactor;
        });
        return this;
    }
}
