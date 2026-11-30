namespace Reeve.Cluster.Redis;

/// <summary>Options of the Redis package. Redis is never the authority: nothing here changes what the library guarantees.</summary>
public sealed class ClusterRedisOptions
{
    /// <summary>
    /// The prefix of every key and channel the library uses in Redis; <c>reeve:</c> by default. Replicas that are to hear each
    /// other share it, and two clusters on one Redis differ in it.
    /// </summary>
    public string KeyPrefix { get; set; } = "reeve:";

    /// <summary>
    /// Whether the start checks that the <c>maxmemory-policy</c> of every Redis primary is <c>noeviction</c> when a kind declares
    /// <c>RedisFence</c> or a Redis claim, single-flight, budget, counter or slot is registered; on by default. Any other policy may
    /// evict a key under memory pressure: a claim, flight or budget key carries a TTL (a counter's, with <c>CounterRetention</c>), which a <c>volatile-*</c> policy evicts
    /// (an evicted claim key ends the grant early, an evicted budget window restarts its count), and a <c>FenceRedis</c> high-water key
    /// and a held slot's set have none, which an <c>allkeys-*</c> policy evicts. A policy the check cannot read (<c>INFO</c> refused by an
    /// ACL or the provider) fails the start as well. A deployment that
    /// turns it off answers for the policy itself. The check's short-lived connection is a clone parsed from the application's
    /// configuration string; settings that string does not carry, such as a password containing <c>,</c> set in code, may be
    /// needed for the check's connection. If they are, the connection cannot authenticate or connect, and the start is refused.
    /// </summary>
    public bool CheckEvictionPolicy { get; set; } = true;

    /// <summary>
    /// The shared secret that authenticates the <c>Ask</c> relay's messages; none by default. Every replica of the cluster
    /// holds the same key, at least 32 bytes (a shorter one fails the start with
    /// <see cref="Reeve.Cluster.ClusterConfigurationException"/>). With a key, every request message and every answer or
    /// decline record carries an HMAC-SHA256 over its whole content, the channel it was sent to, the request id and the time
    /// it was issued, and a replica runs a handler only for a request whose tag verifies, whose time is within
    /// <see cref="AskAuthenticationMaxClockSkew"/> and whose id it has not seen before; a caller reports an answer or a
    /// decline only when its tag verifies. Without a key the relay trusts every writer of the Redis keyspace: anyone who can
    /// publish to the prefix can run a registered <c>IAskHandler</c> and forge its answer, and the start logs a warning.
    /// Bound from configuration as a base64 string; load it from a secret file, a secret store or a table of the
    /// application's own database.
    /// </summary>
#pragma warning disable CA1819 // A key is bytes; the options are read once, at start.
    public byte[]? AskAuthenticationKey { get; set; }
#pragma warning restore CA1819

    /// <summary>
    /// Keys that verify, but do not sign, <c>Ask</c> messages, for a rotation in three rollouts: add the new key here on every
    /// replica; then make it the <see cref="AskAuthenticationKey"/> with the old one here; then drop the old one. A replica
    /// verifies with its own key and these, so each step keeps every pair of replicas hearing each other. Empty by default.
    /// </summary>
    public IList<byte[]> AskAuthenticationPreviousKeys { get; } = [];

    /// <summary>
    /// Whether a replica with an <see cref="AskAuthenticationKey"/> also accepts unauthenticated <c>Ask</c> requests and
    /// answers, as sent by a replica without a key or by an earlier version; off by default. Turn it on only for the rollout
    /// that introduces the key, and off again once every replica has one: while it is on, the key protects nothing.
    /// </summary>
    public bool AcceptUnauthenticatedAsks { get; set; }

    /// <summary>
    /// How far the issue time of an authenticated <c>Ask</c> message may be from this replica's clock; 30 s by default.
    /// A request outside it is ignored, and the caller ends <c>NotTaken</c>. Request ids are remembered for twice this span,
    /// so a captured request cannot be replayed.
    /// </summary>
    public TimeSpan AskAuthenticationMaxClockSkew { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The largest <c>Ask</c> payload, and the largest answer, the relay carries; 1 MiB by default. A larger request is not
    /// sent (the caller ends <c>NotTaken</c>), a larger inbound message or record is ignored, and a larger answer is replaced
    /// by a <c>HandlerError</c>.
    /// </summary>
    public int AskMaxPayloadBytes { get; set; } = 1024 * 1024;

    /// <summary>
    /// How many inbound <c>Ask</c> requests this process handles at once through the relay; 64 by default. A request that
    /// arrives while every slot is busy is not taken, and its caller ends <c>NotTaken</c>.
    /// </summary>
    public int AskMaxConcurrentRequests { get; set; } = 64;

    /// <summary>
    /// The shortest time between two wake-ups of one kind that this process passes on from Redis to its pollers; 50 ms by
    /// default, <see cref="TimeSpan.Zero"/> to pass every one. Wake-ups that arrive sooner are merged into one, delivered when
    /// the interval ends, so a flood of messages on the wake-up channel, forged or not, costs at most one extra database
    /// pass per kind and interval.
    /// </summary>
    public TimeSpan RemoteWakeupMinInterval { get; set; } = TimeSpan.FromMilliseconds(50);
}
