using System.Collections.Concurrent;
using Microsoft.Extensions.Time.Testing;
using Reeve.Cluster;
using Reeve.Cluster.Redis;
using Reeve.Cluster.Wakeup;

namespace Unit.Redis.Wakeup;

using Wakeup = Reeve.Cluster.Wakeup.Wakeup;

public sealed class WakeupPacerTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(50);

    private readonly FakeTimeProvider clock = new();
    private readonly ConcurrentQueue<Wakeup> delivered = new();

    private WakeupPacer Pacer(TimeSpan? interval = null) => new(interval ?? Interval, clock, delivered.Enqueue);

    [Fact]
    public void The_first_wake_up_of_a_quiet_kind_goes_through_at_once()
    {
        using var pacer = Pacer();

        pacer.Offer(new Wakeup(WakeupKind.Appended, 1));

        Assert.Equal(1, Assert.Single(delivered).Seq);
    }

    [Fact]
    public void A_flood_within_one_interval_costs_one_extra_delivery_carrying_the_highest_sequence()
    {
        using var pacer = Pacer();

        for (var seq = 1; seq <= 10_000; seq++)
        {
            pacer.Offer(new Wakeup(WakeupKind.Appended, seq));
        }

        Assert.Single(delivered);
        clock.Advance(Interval);

        Assert.Equal([1L, 10_000L], delivered.Select(w => w.Seq));
    }

    [Fact]
    public void Merged_nudges_keep_one_per_target_and_kinds_are_paced_apart()
    {
        using var pacer = Pacer();

        pacer.Offer(Wakeup.Nudge(WakeupKind.OwnerNudge, "a"));
        pacer.Offer(Wakeup.Nudge(WakeupKind.OwnerNudge, "b"));
        pacer.Offer(Wakeup.Nudge(WakeupKind.OwnerNudge, "c"));
        pacer.Offer(Wakeup.Nudge(WakeupKind.OwnerNudge, "b"));
        pacer.Offer(Wakeup.Nudge(WakeupKind.CommandNudge, "k"));

        Assert.Equal(["a", "k"], delivered.Select(w => w.Target));
        clock.Advance(Interval);

        Assert.Equal(["a", "k", "b", "c"], delivered.Select(w => w.Target).Take(2).Concat(delivered.Skip(2).Select(w => w.Target).Order()));
    }

    [Fact]
    public void A_wake_up_after_a_quiet_interval_goes_through_at_once_again()
    {
        using var pacer = Pacer();

        pacer.Offer(new Wakeup(WakeupKind.Applied, 1));
        clock.Advance(Interval);
        pacer.Offer(new Wakeup(WakeupKind.Applied, 2));

        Assert.Equal([1L, 2L], delivered.Select(w => w.Seq));
    }

    [Fact]
    public void Distinct_targets_beyond_the_bound_are_dropped_and_left_to_the_poll()
    {
        using var pacer = Pacer();

        pacer.Offer(Wakeup.Nudge(WakeupKind.CommandNudge, "first"));
        for (var i = 0; i < WakeupPacer.MaxPendingTargets + 100; i++)
        {
            pacer.Offer(Wakeup.Nudge(WakeupKind.CommandNudge, $"t{i}"));
        }

        clock.Advance(Interval);

        Assert.Equal(1 + WakeupPacer.MaxPendingTargets, delivered.Count);
        Assert.Equal(100, pacer.Dropped);
    }

    [Fact]
    public void A_zero_interval_passes_every_wake_up_and_a_negative_one_is_refused()
    {
        using var pacer = Pacer(TimeSpan.Zero);

        for (var seq = 1; seq <= 5; seq++)
        {
            pacer.Offer(new Wakeup(WakeupKind.Appended, seq));
        }

        Assert.Equal(5, delivered.Count);
        Assert.Throws<ClusterConfigurationException>(() => new WakeupPacer(TimeSpan.FromMilliseconds(-1), clock, _ => { }));
    }

    [Fact]
    public void Nothing_is_delivered_after_dispose()
    {
        var pacer = Pacer();
        pacer.Offer(new Wakeup(WakeupKind.Appended, 1));
        pacer.Offer(new Wakeup(WakeupKind.Appended, 2));

        pacer.Dispose();
        clock.Advance(Interval);
        pacer.Offer(new Wakeup(WakeupKind.Appended, 3));

        Assert.Single(delivered);
    }
}
