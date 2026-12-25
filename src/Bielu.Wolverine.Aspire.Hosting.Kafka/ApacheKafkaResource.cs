using Aspire.Hosting.ApplicationModel;

namespace Bielu.Wolverine.Aspire.Hosting.Kafka;

/// <summary>
/// A single-node Apache Kafka broker in KRaft mode. Its connection string is the bootstrap servers address.
/// </summary>
public sealed class ApacheKafkaResource(string name) : ContainerResource(name), IResourceWithConnectionString
{
    internal const string PrimaryEndpointName = "tcp";
    internal const string InternalEndpointName = "internal";

    public EndpointReference PrimaryEndpoint => field ??= new EndpointReference(this, PrimaryEndpointName);

    public EndpointReference InternalEndpoint => field ??= new EndpointReference(this, InternalEndpointName);

    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{PrimaryEndpoint.Property(EndpointProperty.HostAndPort)}");
}
