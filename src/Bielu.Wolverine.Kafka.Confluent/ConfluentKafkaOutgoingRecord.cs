using Confluent.Kafka.Common.Header;
using Confluent.Kafka.Producer;

namespace Bielu.Wolverine.Kafka.Confluent;

/// <summary>
/// A Kafka record being built from a Wolverine envelope, before it is handed to the Confluent producer.
/// A null <see cref="Value" /> produces a tombstone.
/// </summary>
public sealed class ConfluentKafkaOutgoingRecord
{
    public string? Key { get; set; }

    public byte[]? Value { get; set; }

    public IList<IHeader> Headers { get; } = new List<IHeader>(16);

    public void AddHeader(string key, byte[]? value) => Headers.Add(new ConfluentKafkaHeader(key, value));

    internal ProducerRecord<string, byte[]> ToProducerRecord(string topic) =>
        new(topic, null, Key, Value, Headers);
}

/// <summary>
/// Confluent's own header type is internal, so outgoing headers use this one.
/// </summary>
internal sealed class ConfluentKafkaHeader(string key, byte[]? value) : IHeader
{
    public string Key() => key;

    public byte[]? Value() => value;
}
