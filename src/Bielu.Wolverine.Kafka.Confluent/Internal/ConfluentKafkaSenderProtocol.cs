using Confluent.Kafka.Common;
using Confluent.Kafka.Producer;
using Wolverine.Transports;
using Wolverine.Transports.Sending;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

/// <summary>
/// Sends a Wolverine batch by handing every record to the producer first and only then waiting for the
/// acknowledgements, so the client can batch them on the wire.
/// </summary>
internal sealed class ConfluentKafkaSenderProtocol(ConfluentKafkaTopic topic) : ISenderProtocol
{
    public async Task SendBatchAsync(ISenderCallback callback, OutgoingMessageBatch batch)
    {
        ArgumentNullException.ThrowIfNull(callback);
        ArgumentNullException.ThrowIfNull(batch);

        try
        {
            var producer = await topic.Parent.GetProducerAsync(CancellationToken.None).ConfigureAwait(false);

            var deliveries = new List<AsyncKafkaFuture<RecordMetadata>>(batch.Messages.Count);
            foreach (var envelope in batch.Messages)
            {
                var record = await ConfluentKafkaRecords.ToOutgoingAsync(topic, envelope).ConfigureAwait(false);
                deliveries.Add(await producer.Send(record.ToProducerRecord(envelope.TopicName ?? topic.TopicName))
                    .ConfigureAwait(false));
            }

            foreach (var delivery in deliveries)
            {
                await delivery.Get().ConfigureAwait(false);
            }

            await callback.MarkSuccessfulAsync(batch).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            await callback.MarkProcessingFailureAsync(batch, e).ConfigureAwait(false);
        }
    }
}
