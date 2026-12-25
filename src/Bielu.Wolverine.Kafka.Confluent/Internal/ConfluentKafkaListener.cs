using Confluent.Kafka.Consumer;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

/// <summary>
/// Polls one topic and hands each record to Wolverine. The 4.4 consumer allows one caller at a time, so every
/// consumer call (poll, commit, close) happens on the receive loop; handlers only mark their records finished
/// in the <see cref="OffsetTracker" />, and the loop commits what is safe after each poll.
/// </summary>
#pragma warning disable BIELU010 // Not a wrapper: a Wolverine listener that owns and drives the consumer
internal sealed class ConfluentKafkaListener : IListener
#pragma warning restore BIELU010
{
    // Kafka cannot hand a record back, so a deferred envelope is offered to the receiver again after this pause
    internal static TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(1);

    private readonly ConfluentKafkaTopic _topic;
    private readonly AsyncKafkaConsumer<string, byte[]> _consumer;
    private readonly IReceiver _receiver;
    private readonly ILogger<ConfluentKafkaListener> _logger;
    private readonly OffsetTracker _offsets = new();
    private readonly CancellationTokenSource _stopping;
    private Task? _loop;
    private int _disposed;

    private ConfluentKafkaListener(ConfluentKafkaTopic topic, AsyncKafkaConsumer<string, byte[]> consumer,
        IReceiver receiver, ILogger<ConfluentKafkaListener> logger, CancellationToken runtimeCancellation)
    {
        _topic = topic;
        _consumer = consumer;
        _receiver = receiver;
        _logger = logger;
        _stopping = CancellationTokenSource.CreateLinkedTokenSource(runtimeCancellation);
        Address = topic.Uri;
    }

    public Uri Address { get; }

    public IHandlerPipeline? Pipeline => _receiver.Pipeline;

    public static async Task<ConfluentKafkaListener> StartAsync(ConfluentKafkaTopic topic, IReceiver receiver,
        ILogger<ConfluentKafkaListener> logger, CancellationToken runtimeCancellation)
    {
        var consumer = await topic.Parent.CreateConsumerAsync(topic.BuildConsumerConfig(), runtimeCancellation)
            .ConfigureAwait(false);
        await consumer.Subscribe([topic.TopicName], runtimeCancellation).ConfigureAwait(false);

        var listener = new ConfluentKafkaListener(topic, consumer, receiver, logger, runtimeCancellation);
        listener._loop = Task.Run(listener.receiveLoopAsync, CancellationToken.None);
        return listener;
    }

    private async Task receiveLoopAsync()
    {
        var token = _stopping.Token;
        while (!token.IsCancellationRequested)
        {
            try
            {
                var records = await _consumer.Poll(_topic.PollTimeout, token).ConfigureAwait(false);
                foreach (var record in records)
                {
                    await dispatchAsync(record).ConfigureAwait(false);
                }

                await commitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Error polling Kafka topic {Topic}", _topic.TopicName);
                await Task.Delay(TimeSpan.FromSeconds(1), token).ConfigureAwait(false);
            }
        }
    }

    private async Task dispatchAsync(ConsumerRecord<string, byte[]> record)
    {
        _offsets.Track(record.Topic(), record.Partition(), record.Offset());

        Envelope envelope;
        try
        {
            envelope = ConfluentKafkaRecords.ToEnvelope(_topic, record);
        }
        catch (Exception e)
        {
            // A record that cannot become an envelope never will, so it must not hold its partition back
            _offsets.Complete(record.Topic(), record.Partition(), record.Offset());
            _logger.LogError(e, "Could not map the Kafka record at {Topic}[{Partition}]@{Offset} to an envelope",
                record.Topic(), record.Partition(), record.Offset());
            return;
        }

        await _receiver.ReceivedAsync(this, envelope).ConfigureAwait(false);
    }

    private async Task commitAsync(CancellationToken token)
    {
        var owned = _consumer.Assignment();
        _offsets.Retain(owned);

        var offsets = _offsets.TakeCommittable(owned);
        if (offsets.Count > 0)
        {
            await _consumer.Commit(offsets, token).ConfigureAwait(false);
        }
    }

    public ValueTask CompleteAsync(Envelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (envelope.TopicName != null && envelope.PartitionId.HasValue)
        {
            _offsets.Complete(envelope.TopicName, envelope.PartitionId.Value, envelope.Offset);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask DeferAsync(Envelope envelope)
    {
        var token = _stopping.Token;
        if (token.IsCancellationRequested) return ValueTask.CompletedTask;

        // On its own task: redelivering inside the receiver's call to DeferAsync can recurse without bound
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(RedeliveryDelay, token).ConfigureAwait(false);
                await _receiver.ReceivedAsync(this, envelope).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Stopped: the offset was never committed, so the record comes back on restart
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Error redelivering deferred message {MessageId} at {Uri}", envelope.Id, Address);
            }
        }, CancellationToken.None);

        return ValueTask.CompletedTask;
    }

    public async ValueTask StopAsync()
    {
        if (_stopping.IsCancellationRequested) return;

        await _stopping.CancelAsync().ConfigureAwait(false);
        if (_loop != null)
        {
            await _loop.ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        await StopAsync().ConfigureAwait(false);

        try
        {
            // What the receiver finished while the loop wound down
            await commitAsync(CancellationToken.None).ConfigureAwait(false);
            await _consumer.Close(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, "Error closing the Kafka consumer for {Topic}", _topic.TopicName);
        }

        await _consumer.DisposeAsync().ConfigureAwait(false);
        _stopping.Dispose();
    }
}
