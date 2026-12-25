using System.Collections.Concurrent;
using System.Reflection;
using Bielu.Wolverine.Kafka.Confluent.Internal;
using Confluent.Kafka.Common;
using Confluent.Kafka.Consumer;
using Microsoft.Extensions.Logging.Abstractions;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

/// <summary>
/// The listener's loop against the client's own mock consumer, so failures can be placed exactly.
/// </summary>
public sealed class ListenerTests
{
    private static readonly TopicPartition _partition = new("orders", 0);
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(5);

    private readonly AsyncMockConsumer<string, byte[]> _consumer = new("earliest");
    private readonly ConcurrentQueue<long> _committed = new();
    private readonly RecordingReceiver _receiver = new();
    private int _recordsOnStart;

    [Fact]
    public async Task StopWhileBackingOffAfterAPollError_ShouldStopCleanlyAndCloseTheConsumer()
    {
        var listener = await startAsync(CancellationToken.None);
        _consumer.SetPollException(new KafkaException("broker went away"));
        await Task.Delay(TimeSpan.FromMilliseconds(200));

        await listener.StopAsync();
        await listener.DisposeAsync();

        _consumer.Closed().ShouldBeTrue();
    }

    [Fact]
    public async Task DisposeAfterTheRuntimeWasCancelled_ShouldWaitForTheRunningHandlerBeforeClosing()
    {
        using var runtime = new CancellationTokenSource();
        var handler = new TaskCompletionSource();
        _receiver.OnReceived = _ => handler.Task;
        var listener = await startAsync(runtime.Token);
        addRecord(0);
        await waitUntilAsync(() => !_receiver.Received.IsEmpty);

        await runtime.CancelAsync();
        var disposing = listener.DisposeAsync().AsTask();
        await Task.Delay(TimeSpan.FromMilliseconds(200));
        var closedDuringHandler = _consumer.Closed();
        handler.SetResult();
        await disposing.WaitAsync(_timeout);

        closedDuringHandler.ShouldBeFalse();
        _consumer.Closed().ShouldBeTrue();
    }

    [Fact]
    public async Task StopWhileAHandlerRuns_ShouldCommitTheRecordItFinishes()
    {
        var handler = new TaskCompletionSource();
        _receiver.OnReceived = _ => handler.Task;
        var listener = await startAsync(CancellationToken.None);
        addRecord(0);
        await waitUntilAsync(() => !_receiver.Received.IsEmpty);

        var stopping = listener.StopAsync().AsTask();
        handler.SetResult();
        await stopping.WaitAsync(_timeout);
        await listener.DisposeAsync();

        _committed.ShouldBe([1L]);
    }

    [Fact]
    public async Task ReceiverFailingOnOneRecord_ShouldStillReceiveTheOthersAndRetryIt()
    {
        var failures = 0;
        _receiver.OnReceived = envelope => envelope.Offset == 0 && Interlocked.Increment(ref failures) == 1
            ? throw new InvalidOperationException("inbox unavailable")
            : Task.CompletedTask;
        _recordsOnStart = 3;

        var listener = await startAsync(CancellationToken.None);
        await waitUntilAsync(() => _receiver.Received.Count >= 4);
        await listener.DisposeAsync();

        _receiver.Received.Order().ShouldBe([0L, 0L, 1L, 2L]);
    }

    private async Task<ConfluentKafkaListener> startAsync(CancellationToken runtimeCancellation)
    {
        var topic = new ConfluentKafkaTransport().Topic(_partition.Topic());
        topic.EnvelopeMapper = new ConfluentKafkaEnvelopeMapper(topic);
        topic.PollTimeout = TimeSpan.FromMilliseconds(20);

        // The mock hands out records only for assigned partitions, and only once subscribed
        _consumer.UpdateBeginningOffsets(new Dictionary<TopicPartition, long> { [_partition] = 0 });
        await _consumer.Subscribe([_partition.Topic()], CancellationToken.None);
        await _consumer.Rebalance([_partition]);
        for (var offset = 0; offset < _recordsOnStart; offset++) addRecord(offset);

        return await ConfluentKafkaListener.StartAsync(topic, CommitRecorder.Wrap(_consumer, _committed), _receiver,
            NullLogger<ConfluentKafkaListener>.Instance, _timeout, runtimeCancellation);
    }

    private void addRecord(long offset) =>
        _consumer.AddRecord(new ConsumerRecord<string, byte[]>(_partition.Topic(), 0, offset, "key", [1]));

    private static async Task waitUntilAsync(Func<bool> condition)
    {
        using var cancellation = new CancellationTokenSource(_timeout);
        while (!condition()) await Task.Delay(20, cancellation.Token);
    }

    private sealed class RecordingReceiver : IReceiver
    {
        public ConcurrentQueue<long> Received { get; } = new();
        public Func<Envelope, Task> OnReceived { get; set; } = _ => Task.CompletedTask;
        public IHandlerPipeline Pipeline => null!;

        public async ValueTask ReceivedAsync(IListener listener, Envelope[] messages)
        {
            foreach (var message in messages) await ReceivedAsync(listener, message);
        }

        public async ValueTask ReceivedAsync(IListener listener, Envelope envelope)
        {
            Received.Enqueue(envelope.Offset);
            await OnReceived(envelope);
            await listener.CompleteAsync(envelope);
        }

        public ValueTask DrainAsync() => ValueTask.CompletedTask;

        public void Dispose()
        {
        }
    }
}

/// <summary>
/// Refuses a commit whose token is cancelled, as a client may, and records the offsets of the ones it lets through.
/// The client's mock is sealed, so this wraps its interface.
/// </summary>
public class CommitRecorder : DispatchProxy
{
    private IAsyncConsumer<string, byte[]> _inner = null!;
    private ConcurrentQueue<long> _committed = null!;

    public static IAsyncConsumer<string, byte[]> Wrap(IAsyncConsumer<string, byte[]> inner,
        ConcurrentQueue<long> committed)
    {
        var proxy = Create<IAsyncConsumer<string, byte[]>, CommitRecorder>();
        var recorder = (CommitRecorder)(object)proxy;
        recorder._inner = inner;
        recorder._committed = committed;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod!.Name == "Commit" && args is
                [IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, CancellationToken token])
        {
            if (token.IsCancellationRequested) return Task.FromCanceled(token);
            foreach (var offset in offsets.Values) _committed.Enqueue(offset.Offset());
        }

        return targetMethod.Invoke(_inner, BindingFlags.DoNotWrapExceptions, null, args, null);
    }
}
