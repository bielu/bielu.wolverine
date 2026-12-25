using Confluent.Kafka.Common;
using Confluent.Kafka.Consumer;

namespace Bielu.Wolverine.Kafka.Confluent.Internal;

/// <summary>
/// Works out, per partition, the offset that is safe to commit: the lowest record still being handled, or one
/// past the highest record seen once none is. Records finish out of order under a buffered or durable
/// listener, so committing a finished record's offset directly could skip one still in flight.
/// </summary>
internal sealed class OffsetTracker
{
    private readonly Lock _lock = new();
    private readonly Dictionary<TopicPartition, PartitionState> _partitions = new();

    public void Track(string topic, int partition, long offset)
    {
        lock (_lock)
        {
            var state = stateFor(new TopicPartition(topic, partition));
            state.InFlight.Add(offset);
            state.Highest = Math.Max(state.Highest, offset);
        }
    }

    public void Complete(string topic, int partition, long offset)
    {
        lock (_lock)
        {
            if (_partitions.TryGetValue(new TopicPartition(topic, partition), out var state))
            {
                state.InFlight.Remove(offset);
            }
        }
    }

    /// <summary>
    /// Offsets that moved since the last commit, limited to the partitions this consumer still owns. They are offered
    /// again until <see cref="MarkCommitted" /> says the commit went through.
    /// </summary>
    public Dictionary<TopicPartition, OffsetAndMetadata> GetCommittable(IReadOnlyCollection<TopicPartition> owned)
    {
        var result = new Dictionary<TopicPartition, OffsetAndMetadata>();
        lock (_lock)
        {
            foreach (var (partition, state) in _partitions)
            {
                if (!owned.Contains(partition)) continue;

                var next = state.InFlight.Count > 0 ? state.InFlight.Min : state.Highest + 1;
                if (next <= state.Committed) continue;

                result[partition] = new OffsetAndMetadata(next);
            }
        }

        return result;
    }

    public void MarkCommitted(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets)
    {
        lock (_lock)
        {
            foreach (var (partition, offset) in offsets)
            {
                if (_partitions.TryGetValue(partition, out var state))
                {
                    state.Committed = offset.Offset();
                }
            }
        }
    }

    /// <summary>
    /// Forgets partitions this consumer lost; their uncommitted records go to the new owner.
    /// </summary>
    public void Retain(IReadOnlyCollection<TopicPartition> owned)
    {
        lock (_lock)
        {
            foreach (var partition in _partitions.Keys.Where(x => !owned.Contains(x)).ToArray())
            {
                _partitions.Remove(partition);
            }
        }
    }

    private PartitionState stateFor(TopicPartition partition)
    {
        if (!_partitions.TryGetValue(partition, out var state))
        {
            state = new PartitionState();
            _partitions[partition] = state;
        }

        return state;
    }

    private sealed class PartitionState
    {
        public SortedSet<long> InFlight { get; } = [];
        public long Highest { get; set; } = -1;
        public long Committed { get; set; } = -1;
    }
}
