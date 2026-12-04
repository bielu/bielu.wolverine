using Bielu.Wolverine.Aspire.Hosting.Kafka;

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddApacheKafka("kafka");

builder.AddDotnetProject("orders",
        "../Bielu.Wolverine.Examples.Kafka.Confluent/Bielu.Wolverine.Examples.Kafka.Confluent.csproj")
    .WithReference(kafka)
    .WaitFor(kafka)
    .WithHttpHealthCheck("/health");

await builder.Build().RunAsync().ConfigureAwait(false);
