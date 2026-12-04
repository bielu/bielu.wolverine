using System.Net;
using System.Net.Sockets;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Bielu.Wolverine.Aspire.Hosting.Kafka;

public static class ApacheKafkaBuilderExtensions
{
    public const string DefaultImage = "apache/kafka";

    // Confluent.Kafka 4.4 only speaks the KIP-848 consumer group protocol, which needs Kafka 4.0 or later
    public const string DefaultTag = "4.4.0";

    private const int KafkaPort = 9092;
    private const int InternalPort = 9093;
    private const int ControllerPort = 9094;

    /// <summary>
    /// Adds a single-node Apache Kafka broker. Aspire.Hosting.Kafka is not used because it depends on
    /// Confluent.Kafka 2.x, which cannot load next to the 4.4 client.
    /// </summary>
    /// <param name="builder">The application builder.</param>
    /// <param name="name">The resource name; also the broker's host name on the container network.</param>
    /// <param name="hostPort">Port the broker listens on for the host. Null picks a free one.</param>
    public static IResourceBuilder<ApacheKafkaResource> AddApacheKafka(this IDistributedApplicationBuilder builder,
        string name, int? hostPort = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var kafka = new ApacheKafkaResource(name);

        // Kafka hands clients the address it advertises, not the one they dialled, so the broker must
        // advertise the exact port clients on the host use. Aspire resolves an endpoint port inside a
        // container's own environment as the container-side port, so the host port is chosen up front and
        // published without Aspire's proxy.
        var port = hostPort ?? FreeTcpPort();

        string? connectionString = null;
        builder.Eventing.Subscribe<ConnectionStringAvailableEvent>(kafka, async (_, token) =>
        {
            connectionString = await kafka.ConnectionStringExpression.GetValueAsync(token).ConfigureAwait(false);
        });

        var healthCheckKey = $"{name}_check";
        builder.Services.AddHealthChecks().Add(new HealthCheckRegistration(healthCheckKey,
            _ => new ApacheKafkaHealthCheck(() => connectionString), failureStatus: null, tags: null));

        return builder.AddResource(kafka)
            .WithImage(DefaultImage, DefaultTag)
            .WithEndpoint(port: port, targetPort: KafkaPort, name: ApacheKafkaResource.PrimaryEndpointName,
                isProxied: false)
            .WithEndpoint(targetPort: InternalPort, name: ApacheKafkaResource.InternalEndpointName)
            .WithEnvironment(context =>
            {
                // The image only falls back to its own defaults when no KAFKA_ variable is set, so the whole
                // KRaft configuration is spelled out.
                var env = context.EnvironmentVariables;
                env["KAFKA_NODE_ID"] = "1";
                env["KAFKA_PROCESS_ROLES"] = "broker,controller";
                env["KAFKA_CONTROLLER_QUORUM_VOTERS"] = $"1@localhost:{ControllerPort}";
                env["KAFKA_CONTROLLER_LISTENER_NAMES"] = "CONTROLLER";
                env["KAFKA_LISTENERS"] =
                    $"PLAINTEXT_HOST://:{KafkaPort},PLAINTEXT_INTERNAL://:{InternalPort},CONTROLLER://:{ControllerPort}";
                env["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"] =
                    "PLAINTEXT_HOST:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT";
                env["KAFKA_INTER_BROKER_LISTENER_NAME"] = "PLAINTEXT_INTERNAL";
                env["KAFKA_ADVERTISED_LISTENERS"] =
                    $"PLAINTEXT_HOST://localhost:{port},PLAINTEXT_INTERNAL://{name}:{InternalPort}";
                env["KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"] = "1";
                env["KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR"] = "1";
                env["KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"] = "1";
                env["KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR"] = "1";
                env["KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR"] = "1";
                env["KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS"] = "0";
            })
            .WithHealthCheck(healthCheckKey);
    }

    private static int FreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
