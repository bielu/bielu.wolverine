using Bielu.Wolverine.Kafka.Confluent.Internal;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Confluent.Kafka.Common.Errors;
using JasperFx.Descriptors;
using Microsoft.Extensions.Logging;
using Wolverine.Configuration;
using Wolverine.Runtime;
using Wolverine.Transports;
using Wolverine.Transports.Sending;

namespace Bielu.Wolverine.Kafka.Confluent;

public class ConfluentKafkaTopic
    : Endpoint<IConfluentKafkaEnvelopeMapper, ConfluentKafkaEnvelopeMapper>, IBrokerEndpoint
{
    public ConfluentKafkaTopic(ConfluentKafkaTransport parent, string topicName, EndpointRole role)
        : base(new Uri($"{parent?.Protocol}://topic/{topicName}"), role)
    {
        ArgumentNullException.ThrowIfNull(parent);

        Parent = parent;
        TopicName = topicName;
        EndpointName = topicName;
        BrokerRole = "topic";
    }

    [IgnoreDescription]
    public ConfluentKafkaTransport Parent { get; }

    public string TopicName { get; }

    /// <summary>
    /// Partitions to create the topic with when Wolverine provisions it. Null uses the broker default.
    /// </summary>
    public int? NumberOfPartitions { get; set; }

    /// <summary>
    /// Replication factor to create the topic with when Wolverine provisions it. Null uses the broker default.
    /// </summary>
    public short? ReplicationFactor { get; set; }

    /// <summary>
    /// Consumer settings for this topic's listener only, layered over the transport's.
    /// </summary>
    [IgnoreDescription]
    public Dictionary<string, object?> ConsumerConfig { get; } = new();

    /// <summary>
    /// When true, Wolverine never creates or deletes this topic, for topics another system owns.
    /// </summary>
    public bool IsExternallyOwned { get; set; }

    /// <summary>
    /// How long a poll waits for records before the listener commits and polls again.
    /// </summary>
    public TimeSpan PollTimeout { get; set; } = TimeSpan.FromMilliseconds(500);

    public static string TopicNameForUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        return uri.Segments.Last().Trim('/');
    }

    private bool isMarkerTopic => TopicName == ConfluentKafkaTransport.WolverineTopicsName;

    public override bool AutoStartSendingAgent() => true;

    protected override ConfluentKafkaEnvelopeMapper buildMapper(IWolverineRuntime runtime) => new(this);

    /// <summary>
    /// The settings this topic's consumer is created with. The 4.4 client only supports the KIP-848
    /// consumer group protocol, and offsets are committed by the listener, never automatically.
    /// </summary>
    internal Dictionary<string, object?> BuildConsumerConfig()
    {
        var config = new Dictionary<string, object?>(Parent.ConsumerConfig);
        foreach (var (key, value) in ConsumerConfig) config[key] = value;

        config[ConfluentKafkaConfigKeys.GroupProtocol] = "consumer";
        config[ConfluentKafkaConfigKeys.EnableAutoCommit] = false;
        return config;
    }

    public override async ValueTask<IListener> BuildListenerAsync(IWolverineRuntime runtime, IReceiver receiver)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        EnvelopeMapper ??= BuildMapper(runtime);

        return await ConfluentKafkaListener.StartAsync(this, receiver,
            runtime.LoggerFactory.CreateLogger<ConfluentKafkaListener>(), runtime.DurabilitySettings.DrainTimeout,
            runtime.Cancellation).ConfigureAwait(false);
    }

    protected override ISender CreateSender(IWolverineRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        EnvelopeMapper ??= BuildMapper(runtime);

        if (Mode == EndpointMode.Inline)
        {
            return new ConfluentKafkaSender(this);
        }

        return new BatchedSender(this, new ConfluentKafkaSenderProtocol(this), runtime.Cancellation,
            runtime.LoggerFactory.CreateLogger<ConfluentKafkaSenderProtocol>());
    }

    public override async ValueTask InitializeAsync(ILogger logger)
    {
        if (Parent.AutoProvision && !IsExternallyOwned)
        {
            await SetupAsync(logger).ConfigureAwait(false);
        }
    }

    public async ValueTask<bool> CheckAsync()
    {
        if (isMarkerTopic) return true;

        await using var admin = Parent.CreateAdmin();
        var names = await admin.ListTopics().Names().Get().ConfigureAwait(false);
        return names.Contains(TopicName);
    }

    public async ValueTask SetupAsync(ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(logger);
        if (isMarkerTopic || IsExternallyOwned) return;

        await using var admin = Parent.CreateAdmin();
        try
        {
            var result = admin.CreateTopics([new NewTopic(TopicName, NumberOfPartitions, ReplicationFactor)]);
            await result.All().Get().ConfigureAwait(false);
            logger.LogInformation("Created Kafka topic {Topic}", TopicName);
        }
        catch (ExecutionException e) when (e.InnerException is TopicExistsException)
        {
            // Already there, which is what setup asks for
        }
    }

    public async ValueTask TeardownAsync(ILogger logger)
    {
        if (isMarkerTopic || IsExternallyOwned) return;

        await using var admin = Parent.CreateAdmin();
        try
        {
            await admin.DeleteTopics([TopicName]).All().Get().ConfigureAwait(false);
        }
        catch (ExecutionException e) when (e.InnerException is UnknownTopicOrPartitionException)
        {
            // Already gone
        }
    }
}
