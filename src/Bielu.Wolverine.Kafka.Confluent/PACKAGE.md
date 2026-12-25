# Bielu.Wolverine.Kafka.Confluent

A Kafka transport for [Wolverine](https://wolverinefx.net) 7 built on the
[Confluent.Kafka 4.4 .NET client](https://docs.confluent.io/kafka-clients/dotnet/4.4-preview/overview.html).

Wolverine's own Kafka transport (`WolverineFx.Kafka`) is built on [Dekaf](https://github.com/thomhurst/Dekaf). This
package is an alternative for teams that need Confluent's client.

> **Proof of concept.** Confluent.Kafka `4.4.0-beta.1` is a preview that Confluent supports for evaluation and
> non-production use only.

## Installation

```sh
dotnet add package Bielu.Wolverine.Kafka.Confluent --prerelease
```

Needs WolverineFx 7.4.3 or newer, and Kafka 4.0+ (or Confluent Platform 8.0+ / Confluent Cloud) for listeners.

## Usage

```csharp
builder.Host.UseWolverine(opts =>
{
    opts.UseConfluentKafka("localhost:9092")
        .AutoProvision()
        .ConfigureConsumers(config => config[ConfluentKafkaConfigKeys.AutoOffsetReset] = "earliest");

    opts.PublishMessage<OrderPlaced>().ToConfluentKafkaTopic("orders.placed").Partitions(3);
    opts.ListenToConfluentKafkaTopic("orders.placed").BufferedInMemory();
});
```

Confluent.Kafka 4.4 cannot share a process with Confluent.Kafka 2.x, which rules out `Aspire.Hosting.Kafka`,
`AspNetCore.HealthChecks.Kafka` and `Bielu.AspNetCore.AsyncApi.Scalar.Broker.Kafka` in the same application.

## Documentation

- [What works, and what does not yet](https://github.com/bielu/bielu.wolverine#bieluwolverinekafkaconfluent)
- [Every package in the bielu ecosystem](https://packages.bielu.pl)

## Feedback & Contributing

Copyright (c) 2026 Arkadiusz Biel. Released under the [MIT license](https://licenses.nuget.org/MIT).
Bug reports and contributions are welcome at [the GitHub repository](https://github.com/bielu/bielu.wolverine).
