using Bielu.Wolverine.Aspire.Hosting.Kafka;

var builder = DistributedApplication.CreateBuilder(args);

builder.AddApacheKafka("kafka");

await builder.Build().RunAsync().ConfigureAwait(false);
