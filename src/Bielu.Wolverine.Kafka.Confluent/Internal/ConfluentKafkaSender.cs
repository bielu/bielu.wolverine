using Wolverine;
using Wolverine.Transports.Sending;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

/// <summary>
/// Produces each envelope as it is sent and waits for the broker's acknowledgement.
/// </summary>
internal sealed class ConfluentKafkaSender(ConfluentKafkaTopic topic) : ISender
{
    public bool SupportsNativeScheduledSend => false;

    public Uri Destination { get; } = topic.Uri;

    public async Task<bool> PingAsync()
    {
        try
        {
            return await topic.CheckAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            return false;
        }
    }

    public async ValueTask SendAsync(Envelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var record = await ConfluentKafkaRecords.ToOutgoingAsync(topic, envelope).ConfigureAwait(false);
        var producer = await topic.Parent.GetProducerAsync(CancellationToken.None).ConfigureAwait(false);

        var delivery = await producer.Send(record.ToProducerRecord(envelope.TopicName ?? topic.TopicName))
            .ConfigureAwait(false);
        await delivery.Get().ConfigureAwait(false);
    }
}
