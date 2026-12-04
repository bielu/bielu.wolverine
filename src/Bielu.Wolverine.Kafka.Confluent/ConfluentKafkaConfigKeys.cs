namespace Bielu.Wolverine.Kafka.Confluent;

/// <summary>
/// The Java client property names this transport reads or sets itself.
/// </summary>
public static class ConfluentKafkaConfigKeys
{
    public const string BootstrapServers = "bootstrap.servers";
    public const string ClientId = "client.id";
    public const string GroupId = "group.id";
    public const string GroupProtocol = "group.protocol";
    public const string EnableAutoCommit = "enable.auto.commit";
    public const string AutoOffsetReset = "auto.offset.reset";
}
