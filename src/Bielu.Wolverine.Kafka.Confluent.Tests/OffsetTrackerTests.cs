using Bielu.Wolverine.Kafka.Confluent.Internal;
using Confluent.Kafka.Common;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

public sealed class OffsetTrackerTests
{
    private static readonly TopicPartition _partition = new("orders", 0);

    [Fact]
    public void RecordsFinishedOutOfOrder_ShouldCommitOnlyUpToTheOldestUnfinished()
    {
        var tracker = new OffsetTracker();
        tracker.Track("orders", 0, 10);
        tracker.Track("orders", 0, 11);
        tracker.Track("orders", 0, 12);

        tracker.Complete("orders", 0, 11);
        tracker.Complete("orders", 0, 12);

        tracker.GetCommittable([_partition])[_partition].Offset().ShouldBe(10);
    }

    [Fact]
    public void AllRecordsFinished_ShouldCommitPastTheLastOne()
    {
        var tracker = new OffsetTracker();
        tracker.Track("orders", 0, 10);
        tracker.Track("orders", 0, 11);
        tracker.Complete("orders", 0, 10);
        tracker.Complete("orders", 0, 11);

        tracker.GetCommittable([_partition])[_partition].Offset().ShouldBe(12);
    }

    [Fact]
    public void NothingMovedSinceTheLastCommit_ShouldCommitNothing()
    {
        var tracker = new OffsetTracker();
        tracker.Track("orders", 0, 10);
        tracker.Complete("orders", 0, 10);
        tracker.MarkCommitted(tracker.GetCommittable([_partition]));

        tracker.GetCommittable([_partition]).ShouldBeEmpty();
    }

    [Fact]
    public void CommitThatNeverWentThrough_ShouldOfferTheOffsetAgain()
    {
        var tracker = new OffsetTracker();
        tracker.Track("orders", 0, 10);
        tracker.Complete("orders", 0, 10);
        tracker.GetCommittable([_partition]);

        tracker.GetCommittable([_partition])[_partition].Offset().ShouldBe(11);
    }

    [Fact]
    public void PartitionNoLongerOwned_ShouldNotBeCommitted()
    {
        var tracker = new OffsetTracker();
        tracker.Track("orders", 0, 10);
        tracker.Complete("orders", 0, 10);

        tracker.Retain([]);

        tracker.GetCommittable([_partition]).ShouldBeEmpty();
    }
}
