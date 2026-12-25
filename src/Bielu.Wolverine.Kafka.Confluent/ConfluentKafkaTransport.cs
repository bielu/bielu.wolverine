using System.Collections.Concurrent;
using Confluent.Kafka.Admin;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Producer;
using JasperFx.Core;
using JasperFx.Descriptors;
using Wolverine.Configuration;
using Wolverine.Runtime;
using Wolverine.Runtime.Routing;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent;

/// <summary>
/// A Wolverine transport for Kafka built on the Confluent.Kafka 4.4 client. Clients are configured with the
/// Java client's dotted property names (<c>bootstrap.servers</c>, <c>security.protocol</c>, ...).
/// </summary>
public class ConfluentKafkaTransport : BrokerTransport<ConfluentKafkaTopic>, IAsyncDisposable
{
    public const string DefaultProtocol = "kafka-confluent";

    // Topic used only as the anchor for routing by topic name; it is never created on the broker
    public const string WolverineTopicsName = "wolverine.topics";

    private readonly ConcurrentDictionary<string, ConfluentKafkaTopic> _topics = new();
    private readonly SemaphoreSlim _producerLock = new(1, 1);
    private AsyncKafkaProducer<string, byte[]>? _producer;

    public ConfluentKafkaTransport() : this(DefaultProtocol)
    {
    }

    public ConfluentKafkaTransport(string protocol) : base(protocol, "Kafka Topics (Confluent client)", ["kafka"])
    {
    }

    /// <summary>
    /// Producer settings shared by every topic, keyed by the Java client's property names.
    /// </summary>
    [IgnoreDescription]
    public Dictionary<string, object?> ProducerConfig { get; } = new();

    /// <summary>
    /// Consumer settings shared by every listener, keyed by the Java client's property names.
    /// </summary>
    [IgnoreDescription]
    public Dictionary<string, object?> ConsumerConfig { get; } = new();

    /// <summary>
    /// Admin client settings, used to create, check and delete topics.
    /// </summary>
    [IgnoreDescription]
    public Dictionary<string, object?> AdminConfig { get; } = new();

    public IEnumerable<ConfluentKafkaTopic> Topics => _topics.Values;

    public ConfluentKafkaTopic Topic(string topicName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topicName);
        return _topics.GetOrAdd(topicName, name => new ConfluentKafkaTopic(this, name, EndpointRole.Application));
    }

    public string? BootstrapServers =>
        (ConsumerConfig.GetValueOrDefault(ConfluentKafkaConfigKeys.BootstrapServers)
         ?? ProducerConfig.GetValueOrDefault(ConfluentKafkaConfigKeys.BootstrapServers))?.ToString();

    public override Uri ResourceUri
    {
        get
        {
            var uri = new Uri($"{Protocol}://");
            return BootstrapServers.IsNotEmpty() ? new Uri(uri, BootstrapServers) : uri;
        }
    }

    // Bootstrap servers carry no credentials, unlike the rest of the client settings
    public override string? DescribeEndpoint() => BootstrapServers;

    public override ValueTask ConnectAsync(IWolverineRuntime runtime) => ValueTask.CompletedTask;

    public override IEnumerable<PropertyColumn> DiagnosticColumns() => [];

    protected override IEnumerable<ConfluentKafkaTopic> endpoints() => _topics.Values;

    protected override ConfluentKafkaTopic findEndpointByUri(Uri uri) =>
        Topic(ConfluentKafkaTopic.TopicNameForUri(uri));

    protected override void tryBuildSystemEndpoints(IWolverineRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(runtime);

        ConsumerConfig.TryAdd(ConfluentKafkaConfigKeys.GroupId, runtime.Options.ServiceName);
        ProducerConfig.TryAdd(ConfluentKafkaConfigKeys.ClientId, runtime.Options.ServiceName);

        var topics = Topic(WolverineTopicsName);
        topics.RoutingType = RoutingMode.ByTopic;

        // Runs once per initialization, and there are two when resource setup runs before the host starts
        if (!topics.OutgoingRules.OfType<TopicRoutingRule>().Any())
        {
            topics.OutgoingRules.Add(new TopicRoutingRule());
        }
    }

    /// <summary>
    /// One producer per transport, shared by every topic: the client batches across topics on its own.
    /// </summary>
    internal async ValueTask<AsyncKafkaProducer<string, byte[]>> GetProducerAsync(CancellationToken token)
    {
        if (_producer != null) return _producer;

        await _producerLock.WaitAsync(token).ConfigureAwait(false);
        try
        {
            return _producer ??= await AsyncKafkaProducer<string, byte[]>
                .Create(ProducerConfig, new AsyncStringSerializer(), new AsyncByteArraySerializer(), token)
                .ConfigureAwait(false);
        }
        finally
        {
            _producerLock.Release();
        }
    }

    internal Task<AsyncKafkaConsumer<string, byte[]>> CreateConsumerAsync(
        IReadOnlyDictionary<string, object?> config, CancellationToken token) =>
        AsyncKafkaConsumer<string, byte[]>.Create(config, new AsyncStringDeserializer(),
            new AsyncByteArrayDeserializer(), token);

    internal IAsyncAdmin CreateAdmin() => AsyncAdmin.Create(AdminConfig);

    public async ValueTask DisposeAsync()
    {
        if (_producer != null)
        {
            await _producer.Close(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await _producer.DisposeAsync().ConfigureAwait(false);
            _producer = null;
        }

        _producerLock.Dispose();
        GC.SuppressFinalize(this);
    }
}
