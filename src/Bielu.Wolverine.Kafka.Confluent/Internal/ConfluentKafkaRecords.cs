using Confluent.Kafka.Consumer;
using Wolverine;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

internal static class ConfluentKafkaRecords
{
    /// <summary>
    /// The record key is the envelope's partition key, so messages with the same key stay in order on one
    /// partition. Without one the record has no key and the producer spreads records across partitions.
    /// </summary>
    public static async ValueTask<ConfluentKafkaOutgoingRecord> ToOutgoingAsync(ConfluentKafkaTopic topic,
        Envelope envelope)
    {
        var record = new ConfluentKafkaOutgoingRecord
        {
            Key = string.IsNullOrEmpty(envelope.PartitionKey) ? null : envelope.PartitionKey,
            Value = await envelope.GetDataAsync().ConfigureAwait(false)
        };

        topic.EnvelopeMapper!.MapEnvelopeToOutgoing(envelope, record);
        return record;
    }

    public static Envelope ToEnvelope(ConfluentKafkaTopic topic, ConsumerRecord<string, byte[]> record)
    {
        var envelope = new Envelope
        {
            Data = record.Value(),
            TopicName = record.Topic(),
            PartitionId = record.Partition(),
            Offset = record.Offset(),
            PartitionKey = record.Key()
        };

        topic.EnvelopeMapper!.MapIncomingToEnvelope(envelope, record);
        envelope.MessageType ??= topic.MessageType?.FullName;
        return envelope;
    }
}
