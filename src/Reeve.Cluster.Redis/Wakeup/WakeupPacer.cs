using Reeve.Cluster.Wakeup;

namespace Reeve.Cluster.Redis;

using Wakeup = Reeve.Cluster.Wakeup.Wakeup;

/// <summary>
/// Passes wake-ups from Redis on to this process's pollers at most once per kind and interval. The first wake-up of a quiet
/// kind goes through at once; those that follow within the interval are merged (one per target, the highest sequence) and
/// delivered together when it ends. A wake-up only shortens a poll, so merging loses nothing; it bounds what a flood on the
/// channel, forged or not, can cost the database.
/// </summary>
internal sealed class WakeupPacer : IDisposable
{
    internal const int MaxPendingTargets = 256;

    private readonly TimeSpan interval;
    private readonly TimeProvider time;
    private readonly Action<Wakeup> deliver;
    private readonly Dictionary<WakeupKind, Lane> lanes = [];
    private bool disposed;

    public WakeupPacer(TimeSpan interval, TimeProvider time, Action<Wakeup> deliver)
    {
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(deliver);
        if (interval < TimeSpan.Zero)
        {
            throw new ClusterConfigurationException(ClusterConfigurationReason.RedisOptionsInvalid, "ClusterRedisOptions.RemoteWakeupMinInterval must not be negative.");
        }

        this.interval = interval;
        this.time = time;
        this.deliver = deliver;
    }

    internal int Dropped { get; private set; }

    public void Offer(Wakeup wakeup)
    {
        if (interval == TimeSpan.Zero)
        {
            deliver(wakeup);
            return;
        }

        lock (lanes)
        {
            if (disposed)
            {
                return;
            }

            if (!lanes.TryGetValue(wakeup.Kind, out var lane))
            {
                lanes[wakeup.Kind] = lane = new Lane();
            }

            var now = time.GetTimestamp();
            if (lane.Timer is null && (lane.Last is not { } last || time.GetElapsedTime(last, now) >= interval))
            {
                lane.Last = now;
            }
            else
            {
                var target = wakeup.Target ?? string.Empty;
                if (lane.Pending.TryGetValue(target, out var held))
                {
                    lane.Pending[target] = held.Seq >= wakeup.Seq ? held : wakeup;
                }
                else if (lane.Pending.Count < MaxPendingTargets)
                {
                    lane.Pending[target] = wakeup;
                }
                else
                {
                    Dropped++;
                }

                if (lane.Timer is null)
                {
                    var wait = interval - time.GetElapsedTime(lane.Last!.Value, now);
                    var kind = wakeup.Kind;
                    lane.Timer = time.CreateTimer(_ => Flush(kind), null, wait > TimeSpan.Zero ? wait : TimeSpan.Zero, Timeout.InfiniteTimeSpan);
                }

                return;
            }
        }

        deliver(wakeup);
    }

    public void Dispose()
    {
        lock (lanes)
        {
            disposed = true;
            foreach (var lane in lanes.Values)
            {
                lane.Timer?.Dispose();
                lane.Timer = null;
                lane.Pending.Clear();
            }
        }
    }

    private void Flush(WakeupKind kind)
    {
        Wakeup[] due;
        lock (lanes)
        {
            if (disposed || !lanes.TryGetValue(kind, out var lane))
            {
                return;
            }

            lane.Timer?.Dispose();
            lane.Timer = null;
            lane.Last = time.GetTimestamp();
            due = [.. lane.Pending.Values];
            lane.Pending.Clear();
        }

        foreach (var wakeup in due)
        {
            deliver(wakeup);
        }
    }

    private sealed class Lane
    {
        public Dictionary<string, Wakeup> Pending { get; } = new(StringComparer.Ordinal);

        public long? Last { get; set; }

        public ITimer? Timer { get; set; }
    }
}
