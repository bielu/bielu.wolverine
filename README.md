# Bielu.Wolverine

Community extensions for [Wolverine](https://wolverinefx.net), maintained outside the Wolverine repository.

| Package | What it is |
|---------|------------|
| `Bielu.Wolverine.Kafka.Confluent` | A Kafka transport for Wolverine 7 built on the [Confluent.Kafka 4.4 .NET client](https://docs.confluent.io/kafka-clients/dotnet/4.4-preview/overview.html) |

> **Proof of concept.** Wolverine 7's own Kafka transport (`WolverineFx.Kafka`) is built on
> [Dekaf](https://github.com/thomhurst/Dekaf). This package is an alternative for teams that need Confluent's
> client. It needs Wolverine `7.4.3` or newer, and depends on a prerelease, Confluent.Kafka `4.4.0-beta.1`, which
> Confluent supports for evaluation and non-production use only.

## Bielu.Wolverine.Kafka.Confluent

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

Clients are configured with the Java client's property names, as Confluent.Kafka 4.4 is:

```csharp
opts.UseConfluentKafka("broker:9092")
    .ConfigureClient(config =>
    {
        config["security.protocol"] = "SASL_SSL";
        config["sasl.mechanism"] = "PLAIN";
        config["sasl.jaas.config"] = "...";
    });
```

Endpoint URIs use the `kafka-confluent://topic/<name>` scheme, which keeps them apart from `WolverineFx.Kafka`'s
`kafka://` endpoints (running both in one application is not tested yet).

### What works

- Publishing to and listening on topics, with inline and buffered endpoints (durable endpoints use the same
  listener contract but are not covered by tests yet)
- Batched sending (records are handed to the producer together, then acknowledged together)
- Envelope metadata in record headers; the envelope's partition key becomes the record key and comes back as the
  partition key on receipt
- Offsets committed by the listener, only up to the oldest record still being handled, so a restart never skips
  an unfinished record
- Topic provisioning (`AutoProvision()`, setup, check, teardown) and externally owned topics
- Per-listener consumer groups and consumer settings
- Receive loop health, reported to Wolverine per listener, including a loop Kafka refuses permission to read

### Not there yet

- Native dead letter topics, retry topics, topic replay, multi-tenant brokers and sharded topics, which
  `WolverineFx.Kafka` has
- Its broker health check, waiting for running handlers before a rebalance takes their partition away, and rebuilding
  a listener whose consumer has failed for good
- A reply topic per node. `InvokeAsync<T>()` over this transport is answered on one of the application's own Kafka
  listeners (mark it with `UseForReplies()`), which only works reliably with a single node, and fails at once when
  there is none
- Two Wolverine behaviours that only Wolverine's own transports can opt into, because the interfaces are
  internal: a buffered listener pausing in place under back pressure (`IPausesForBackPressure`) and settling
  records after handling (`ISettlesAfterHandlingListener`). Wolverine stops and restarts the listener instead, so
  records still queued in memory at that point are fetched, and can be handled, a second time.
- Anything Confluent.Kafka 4.4 does not have yet: SASL other than PLAIN, Schema Registry, a log handler API (the
  client logs to stderr through `RUST_LOG`), and musl/Alpine images. Consumers need Kafka 4.0+ (or Confluent
  Platform 8.0+ / Confluent Cloud), because 4.4 only supports the KIP-848 consumer group protocol.
- Confluent.Kafka 4.4 cannot share a process with Confluent.Kafka 2.x. That rules out `Aspire.Hosting.Kafka`,
  `AspNetCore.HealthChecks.Kafka` and `Bielu.AspNetCore.AsyncApi.Scalar.Broker.Kafka` in the same application, among
  others.
- `Bielu.AspNetCore.AsyncApi.Wolverine` adds its Kafka channel binding only to `kafka://` endpoints, so topics of
  this transport are documented without one.

## Repository layout

| Path | Purpose |
|------|---------|
| `src/Bielu.Wolverine.Kafka.Confluent/` | The transport package |
| `src/Bielu.Wolverine.Kafka.Confluent.Tests/` | Unit tests, and integration tests against a Kafka broker started by Aspire |
| `src/Bielu.Wolverine.Kafka.Confluent.Tests.AppHost/` | The Aspire AppHost the integration tests start |
| `src/Bielu.Wolverine.Aspire.Hosting.Kafka/` | Aspire hosting for a plain `apache/kafka` container (not packed) |
| `src/Bielu.Wolverine.Examples.*` | An Aspire example: an orders API publishing through Kafka, and its end-to-end test |

## Running the example

```bash
dotnet run --project src/Bielu.Wolverine.Examples.AppHost
```

The Aspire dashboard shows the Kafka broker and the `orders` service. Place an order and look it up once it has
been shipped:

```bash
curl -X POST http://localhost:5181/orders -H 'Content-Type: application/json' \
  -d '{"customer":"customer-1","total":42.5}'
curl http://localhost:5181/orders/<orderId>
```

## Building and testing

```bash
dotnet build src/Bielu.Wolverine.slnx
dotnet test src/Bielu.Wolverine.slnx
```

The integration tests and the example need a container runtime. With Podman instead of Docker, set
`DOTNET_ASPIRE_CONTAINER_RUNTIME=podman`.

## The bielu ecosystem

This repository follows the conventions of the other bielu packages, listed at
[packages.bielu.pl](https://packages.bielu.pl).

## License

MIT. See [LICENSE](LICENSE) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
