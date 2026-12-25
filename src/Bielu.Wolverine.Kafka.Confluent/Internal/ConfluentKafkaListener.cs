using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Consumer;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

/// <summary>
/// Polls one topic and hands each record to Wolverine. The 4.4 consumer allows one caller at a time, so every
/// consumer call (poll, commit, close) happens on the receive loop; handlers only mark their records finished
/// in the <see cref="OffsetTracker" />, and the loop commits what is safe after each poll. The consumer is closed only
/// once the loop has ended.
/// </summary>
#pragma warning disable BIELU010 // Not a wrapper: a Wolverine listener that owns and drives the consumer
internal sealed class ConfluentKafkaListener : IListener, IReportReceiveLoopHealth
#pragma warning restore BIELU010
{
    // Kafka cannot hand a record back, so a deferred envelope is offered to the receiver again after this pause
    internal static TimeSpan RedeliveryDelay { get; set; } = TimeSpan.FromSeconds(1);

    private readonly ConfluentKafkaTopic _topic;
    private readonly IAsyncConsumer<string, byte[]> _consumer;
    private readonly IReceiver _receiver;
    private readonly ILogger<ConfluentKafkaListener> _logger;
    private readonly OffsetTracker _offsets = new();
    private readonly BackgroundReceiveLoop _loop;
    private readonly TimeSpan _drainTimeout;

    // Captured once: DeferAsync can run after the loop is disposed, when its token can no longer be read
    private readonly CancellationToken _stopping;
    private int _disposed;

    private ConfluentKafkaListener(ConfluentKafkaTopic topic, IAsyncConsumer<string, byte[]> consumer,
        IReceiver receiver, ILogger<ConfluentKafkaListener> logger, TimeSpan drainTimeout,
        CancellationToken runtimeCancellation)
    {
        _topic = topic;
        _consumer = consumer;
        _receiver = receiver;
        _logger = logger;
        _drainTimeout = drainTimeout;
        Address = topic.Uri;

        _loop = new BackgroundReceiveLoop(Address, logger, receiveOnceAsync, runtimeCancellation)
        {
            IsNotAuthorized = isNotAuthorized
        };
        _stopping = _loop.Token;
    }

    public Uri Address { get; }

    public IHandlerPipeline? Pipeline => _receiver.Pipeline;

    public ReceiveLoopStatus ReceiveLoopStatus => _loop.ReceiveLoopStatus;

    public DateTimeOffset? LastReceiveLoopActivityAt => _loop.LastReceiveLoopActivityAt;

    public static async Task<ConfluentKafkaListener> StartAsync(ConfluentKafkaTopic topic, IReceiver receiver,
        ILogger<ConfluentKafkaListener> logger, TimeSpan drainTimeout, CancellationToken runtimeCancellation)
    {
        var consumer = await topic.Parent.CreateConsumerAsync(topic.BuildConsumerConfig(), runtimeCancellation)
            .ConfigureAwait(false);
        return await StartAsync(topic, consumer, receiver, logger, drainTimeout, runtimeCancellation)
            .ConfigureAwait(false);
    }

    internal static async Task<ConfluentKafkaListener> StartAsync(ConfluentKafkaTopic topic,
        IAsyncConsumer<string, byte[]> consumer, IReceiver receiver, ILogger<ConfluentKafkaListener> logger,
        TimeSpan drainTimeout, CancellationToken runtimeCancellation)
    {
        await consumer.Subscribe([topic.TopicName], runtimeCancellation).ConfigureAwait(false);

        var listener = new ConfluentKafkaListener(topic, consumer, receiver, logger, drainTimeout,
            runtimeCancellation);
        listener._loop.Start();
        return listener;
    }

    private static bool isNotAuthorized(Exception exception)
    {
        for (var e = exception; e != null; e = e.InnerException)
        {
            if (e is AuthorizationException) return true;
        }

        return false;
    }

    // Always reports work done: the poll itself waits on a quiet topic, so the loop needs no idle delay
    private async Task<bool> receiveOnceAsync(CancellationToken token)
    {
        var records = await _consumer.Poll(_topic.PollTimeout, token).ConfigureAwait(false);

        // The whole batch before any of it is dispatched, so no commit can pass a record that was never handled
        foreach (var record in records)
        {
            _offsets.Track(record.Topic(), record.Partition(), record.Offset());
        }

        foreach (var record in records)
        {
            // Stopping: the rest was never handled, so it is not committed and comes back to the next consumer
            if (token.IsCancellationRequested) return true;

            await dispatchAsync(record).ConfigureAwait(false);
        }

        await commitAsync(token).ConfigureAwait(false);
        return true;
    }

    private async Task dispatchAsync(ConsumerRecord<string, byte[]> record)
    {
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

        await deliverAsync(envelope).ConfigureAwait(false);
    }

    // A receiver that fails (its inbox database is down, say) gets the envelope again later: Kafka will not send the
    // record a second time to this consumer
    private async Task deliverAsync(Envelope envelope)
    {
        try
        {
            await _receiver.ReceivedAsync(this, envelope).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Error receiving message {MessageId} at {Uri}; offering it again in {Delay}",
                envelope.Id, Address, RedeliveryDelay);
            await DeferAsync(envelope).ConfigureAwait(false);
        }
    }

    private async Task commitAsync(CancellationToken token)
    {
        var owned = _consumer.Assignment();
        _offsets.Retain(owned);

        var offsets = _offsets.GetCommittable(owned);
        if (offsets.Count > 0)
        {
            await _consumer.Commit(offsets, token).ConfigureAwait(false);
            _offsets.MarkCommitted(offsets);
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
        if (_stopping.IsCancellationRequested) return ValueTask.CompletedTask;

        // On its own task: redelivering inside the receiver's call to DeferAsync can recurse without bound
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(RedeliveryDelay, _stopping).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Stopped: the offset was never committed, so the record comes back on restart
                return;
            }

            await deliverAsync(envelope).ConfigureAwait(false);
        }, CancellationToken.None);

        return ValueTask.CompletedTask;
    }

    public async ValueTask StopAsync() => await _loop.StopAsync(_drainTimeout).ConfigureAwait(false);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        var closing = closeAsync();
        try
        {
            await closing.WaitAsync(_drainTimeout).ConfigureAwait(false);
        }
        catch (System.TimeoutException)
        {
            // Closing now would be a second caller on the consumer, so it is left to finish behind the handler
            _logger.LogWarning(
                "The Kafka listener for {Topic} did not finish within the drain timeout of {DrainTimeout}; its consumer closes once the running handler returns",
                _topic.TopicName, _drainTimeout);
        }
    }

    private async Task closeAsync()
    {
        // Waits for the loop to end: until then the consumer is the loop's alone
        await _loop.DisposeAsync().ConfigureAwait(false);

        try
        {
            // What the receiver finished while the loop wound down
            await commitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, "Error committing the last offsets for {Topic}", _topic.TopicName);
        }

        try
        {
            await _consumer.Close(CancellationToken.None).ConfigureAwait(false);
            await _consumer.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, "Error closing the Kafka consumer for {Topic}", _topic.TopicName);
        }
    }
}
