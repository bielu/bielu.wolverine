using System.Collections;
using Bielu.Wolverine.Kafka.Confluent.Internal;
using Confluent.Kafka.Common.Header;
using Confluent.Kafka.Common.Record;
using Confluent.Kafka.Consumer;
using Wolverine;
using Wolverine.Configuration;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

public sealed class EnvelopeMapperTests
{
    [Fact]
    public async Task Envelope_ShouldSurviveTheTripThroughAKafkaRecord()
    {
        var topic = new ConfluentKafkaTopic(new ConfluentKafkaTransport(), "orders", EndpointRole.Application);
        topic.EnvelopeMapper = new ConfluentKafkaEnvelopeMapper(topic);

        var sent = new Envelope
        {
            Data = [1, 2, 3],
            MessageType = "order-placed",
            ContentType = "application/json",
            CorrelationId = "correlation-1",
            PartitionKey = "customer-7"
        };
        sent.Headers["tenant-region"] = "eu-west";

        var outgoing = await ConfluentKafkaRecords.ToOutgoingAsync(topic, sent);
        var incoming = new ConsumerRecord<string, byte[]>("orders", 2, 41, 0, TimestampType.CREATE_TIME, -1, -1,
            outgoing.Key, outgoing.Value, new TestHeaders(outgoing.Headers), null);

        var received = ConfluentKafkaRecords.ToEnvelope(topic, incoming);

        outgoing.Key.ShouldBe("customer-7");
        received.Id.ShouldBe(sent.Id);
        received.Data.ShouldBe(sent.Data);
        received.MessageType.ShouldBe("order-placed");
        received.CorrelationId.ShouldBe("correlation-1");
        received.Headers["tenant-region"].ShouldBe("eu-west");
        received.PartitionKey.ShouldBe("customer-7");
        received.PartitionId.ShouldBe(2);
        received.Offset.ShouldBe(41);
    }

    private sealed class TestHeaders(IEnumerable<IHeader> headers) : IHeaders
    {
        private readonly List<IHeader> _headers = [.. headers];

        public IHeaders Add(IHeader header)
        {
            _headers.Add(header);
            return this;
        }

        public IHeaders Add(string key, byte[]? value) => throw new NotSupportedException();

        public IHeaders Remove(string key)
        {
            _headers.RemoveAll(x => x.Key() == key);
            return this;
        }

        public IHeader? LastHeader(string key) => _headers.LastOrDefault(x => x.Key() == key);

        public IEnumerable<IHeader> Headers(string key) => _headers.Where(x => x.Key() == key);

        public IHeader[] ToArray() => [.. _headers];

        public IEnumerator<IHeader> GetEnumerator() => _headers.GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
