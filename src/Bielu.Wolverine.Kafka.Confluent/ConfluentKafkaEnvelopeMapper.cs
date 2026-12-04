using System.Text;
using Confluent.Kafka.Consumer;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent;

public interface IConfluentKafkaEnvelopeMapper
    : IEnvelopeMapper<ConsumerRecord<string, byte[]>, ConfluentKafkaOutgoingRecord>;

/// <summary>
/// Maps Wolverine envelope metadata to and from Kafka record headers, UTF-8 encoded.
/// </summary>
public class ConfluentKafkaEnvelopeMapper(Endpoint endpoint)
    : EnvelopeMapper<ConsumerRecord<string, byte[]>, ConfluentKafkaOutgoingRecord>(endpoint),
        IConfluentKafkaEnvelopeMapper
{
    protected override void writeOutgoingHeader(ConfluentKafkaOutgoingRecord outgoing, string key, string value)
    {
        outgoing.AddHeader(key, Encoding.UTF8.GetBytes(value));
    }

    protected override bool tryReadIncomingHeader(ConsumerRecord<string, byte[]> incoming, string key,
        out string? value)
    {
        var header = incoming.Headers().LastHeader(key);
        value = header?.Value() is { } bytes ? Encoding.UTF8.GetString(bytes) : null;
        return header != null;
    }

    protected override void writeIncomingHeaders(ConsumerRecord<string, byte[]> incoming, Envelope envelope)
    {
        foreach (var header in incoming.Headers())
        {
            envelope.Headers[header.Key()] = header.Value() is { } bytes ? Encoding.UTF8.GetString(bytes) : null;
        }
    }
}
