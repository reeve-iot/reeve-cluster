using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;

namespace Reeve.Cluster.Redis.Relay;

internal enum AskOpen
{
    Verified,

    Unauthenticated,

    Forged,

    Stale,

    Replayed,

    Malformed,
}

internal readonly record struct Opened(AskOpen Verdict, byte[]? Body)
{
    public bool Accepted => Body is not null;
}

/// <summary>
/// Seals and opens the relay's request messages and outcome records. A sealed value is the version-1 encoding with its
/// first byte set to <see cref="SealedVersion"/>, followed by the issue time (Unix milliseconds, big-endian) and an
/// HMAC-SHA256 over a domain label, the purpose, the channel the request was sent to, the request id, the sealed bytes
/// before the tag and the issue time. Without a key nothing is sealed, and every value is accepted as it is.
/// </summary>
internal sealed class AskAuthenticator
{
    public const byte SealedVersion = 2;

    public const int MinimumKeyBytes = 32;

    public const int Overhead = TimeBytes + TagBytes;

    private const int TimeBytes = 8;

    private const int TagBytes = 32;

    private const int SeenCapacity = 1 << 20;

    private static readonly byte[] Label = Encoding.ASCII.GetBytes("reeve-cluster/ask-relay/v2");

    private readonly byte[]? key;
    private readonly byte[][] verifying;
    private readonly bool acceptUnauthenticated;
    private readonly TimeSpan skew;
    private readonly TimeProvider time;
    private readonly ConcurrentDictionary<Guid, long> seen = new();
    private long nextSweep;

    public AskAuthenticator(byte[]? key, IEnumerable<byte[]>? previousKeys, bool acceptUnauthenticated, TimeSpan skew, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(time);
        var previous = previousKeys?.Where(k => k is not null).ToArray() ?? [];
        if (key is { Length: < MinimumKeyBytes } || previous.Any(k => k.Length < MinimumKeyBytes))
        {
            throw new ClusterConfigurationException(
                ClusterConfigurationReason.RedisOptionsInvalid,
                $"An Ask authentication key must have at least {MinimumKeyBytes} bytes (ClusterRedisOptions.AskAuthenticationKey and AskAuthenticationPreviousKeys).");
        }

        if (key is null && previous.Length > 0)
        {
            throw new ClusterConfigurationException(
                ClusterConfigurationReason.RedisOptionsInvalid,
                "ClusterRedisOptions.AskAuthenticationPreviousKeys is set without an AskAuthenticationKey; set the current key as well.");
        }

        if (skew <= TimeSpan.Zero)
        {
            throw new ClusterConfigurationException(ClusterConfigurationReason.RedisOptionsInvalid, "ClusterRedisOptions.AskAuthenticationMaxClockSkew must be positive.");
        }

        this.key = key is null ? null : [.. key];
        verifying = key is null ? [] : [this.key!, .. previous.Select(k => (byte[])[.. k])];
        this.acceptUnauthenticated = acceptUnauthenticated;
        this.skew = skew;
        this.time = time;
    }

    public static AskAuthenticator None { get; } = new(null, null, acceptUnauthenticated: true, TimeSpan.FromSeconds(30), TimeProvider.System);

    public bool Enabled => key is not null;

    public bool AcceptsUnauthenticated => key is null || acceptUnauthenticated;

    public TimeSpan MaxClockSkew => skew;

    internal int Remembered => seen.Count;

    public byte[] Seal(char purpose, string channel, Guid requestId, byte[] unsealed)
    {
        ArgumentNullException.ThrowIfNull(unsealed);
        if (key is null)
        {
            return unsealed;
        }

        var sealedBytes = new byte[unsealed.Length + Overhead];
        unsealed.CopyTo(sealedBytes, 0);
        sealedBytes[0] = SealedVersion;
        BinaryPrimitives.WriteInt64BigEndian(sealedBytes.AsSpan(unsealed.Length, TimeBytes), time.GetUtcNow().ToUnixTimeMilliseconds());
        Tag(key, purpose, channel, requestId, sealedBytes.AsSpan(0, unsealed.Length + TimeBytes), sealedBytes.AsSpan(unsealed.Length + TimeBytes));
        return sealedBytes;
    }

    /// <summary>Opens a request message; <paramref name="idOf"/> reads the request id out of the unsealed bytes.</summary>
    public Opened OpenRequest(string channel, ReadOnlySpan<byte> value, Func<byte[], Guid?> idOf)
    {
        ArgumentNullException.ThrowIfNull(idOf);
        if (value.Length < 2)
        {
            return new Opened(AskOpen.Malformed, null);
        }

        if (value[0] != SealedVersion)
        {
            return Unsealed(value);
        }

        if (value.Length < 2 + Overhead)
        {
            return new Opened(AskOpen.Malformed, null);
        }

        var body = Strip(value);
        if (key is null)
        {
            return new Opened(AskOpen.Unauthenticated, body);
        }

        if (idOf(body) is not { } id)
        {
            return new Opened(AskOpen.Malformed, null);
        }

        if (!Verifies('q', channel, id, value))
        {
            return new Opened(AskOpen.Forged, null);
        }

        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var issued = IssuedAt(value);
        if (Math.Abs(now - issued) > (long)skew.TotalMilliseconds)
        {
            return new Opened(AskOpen.Stale, null);
        }

        Sweep(now);
        if (seen.Count >= SeenCapacity || !seen.TryAdd(id, now + (2 * (long)skew.TotalMilliseconds)))
        {
            return new Opened(AskOpen.Replayed, null);
        }

        return new Opened(AskOpen.Verified, body);
    }

    /// <summary>Opens an outcome record of the request <paramref name="requestId"/> sent to <paramref name="channel"/>.</summary>
    public Opened OpenRecord(string channel, Guid requestId, ReadOnlySpan<byte> value, DateTimeOffset notBefore)
    {
        if (value.Length < 2)
        {
            return new Opened(AskOpen.Malformed, null);
        }

        if (value[0] != SealedVersion)
        {
            return Unsealed(value);
        }

        if (value.Length < 2 + Overhead)
        {
            return new Opened(AskOpen.Malformed, null);
        }

        if (key is null)
        {
            return new Opened(AskOpen.Unauthenticated, Strip(value));
        }

        if (!Verifies('c', channel, requestId, value))
        {
            return new Opened(AskOpen.Forged, null);
        }

        var issued = IssuedAt(value);
        if (issued < (notBefore - skew).ToUnixTimeMilliseconds() || issued > (time.GetUtcNow() + skew).ToUnixTimeMilliseconds())
        {
            return new Opened(AskOpen.Stale, null);
        }

        return new Opened(AskOpen.Verified, Strip(value));
    }

    private Opened Unsealed(ReadOnlySpan<byte> value) =>
        AcceptsUnauthenticated ? new Opened(AskOpen.Unauthenticated, value.ToArray()) : new Opened(AskOpen.Forged, null);

    private static byte[] Strip(ReadOnlySpan<byte> value)
    {
        var body = value[..^Overhead].ToArray();
        body[0] = AskCellCodec.Version;
        return body;
    }

    private static long IssuedAt(ReadOnlySpan<byte> value) => BinaryPrimitives.ReadInt64BigEndian(value.Slice(value.Length - Overhead, TimeBytes));

    private bool Verifies(char purpose, string channel, Guid requestId, ReadOnlySpan<byte> value)
    {
        Span<byte> expected = stackalloc byte[TagBytes];
        var signed = value[..^TagBytes];
        var tag = value[^TagBytes..];
        foreach (var candidate in verifying)
        {
            Tag(candidate, purpose, channel, requestId, signed, expected);
            if (CryptographicOperations.FixedTimeEquals(expected, tag))
            {
                return true;
            }
        }

        return false;
    }

    private static void Tag(byte[] key, char purpose, string channel, Guid requestId, ReadOnlySpan<byte> signed, Span<byte> destination)
    {
        using var hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, key);
        Span<byte> scratch = stackalloc byte[16];
        hmac.AppendData(Label);
        scratch[0] = (byte)purpose;
        hmac.AppendData(scratch[..1]);
        var channelBytes = Encoding.UTF8.GetBytes(channel);
        BinaryPrimitives.WriteInt32BigEndian(scratch, channelBytes.Length);
        hmac.AppendData(scratch[..4]);
        hmac.AppendData(channelBytes);
        requestId.TryWriteBytes(scratch);
        hmac.AppendData(scratch);
        hmac.AppendData(signed);
        hmac.GetHashAndReset(destination);
    }

    private void Sweep(long now)
    {
        var due = Interlocked.Read(ref nextSweep);
        if (now < due || Interlocked.CompareExchange(ref nextSweep, now + (long)skew.TotalMilliseconds, due) != due)
        {
            return;
        }

        foreach (var (id, expires) in seen)
        {
            if (expires <= now)
            {
                seen.TryRemove(id, out _);
            }
        }
    }
}

internal sealed record AskRelayGuards(AskAuthenticator Authenticator, int MaxPayloadBytes, int MaxConcurrentRequests)
{
    public const int DefaultMaxPayloadBytes = 1024 * 1024;

    public const int DefaultMaxConcurrentRequests = 64;

    public const int MaxErrorChars = 4096;

    private const int Slack = 64 * 1024;

    public static AskRelayGuards Default { get; } = new(AskAuthenticator.None, DefaultMaxPayloadBytes, DefaultMaxConcurrentRequests);

    /// <summary>The longest request message or record the relay reads: the payload bound plus the envelope's own fields.</summary>
    public int MaxMessageBytes => MaxPayloadBytes > int.MaxValue - Slack ? int.MaxValue : MaxPayloadBytes + Slack;

    public static AskRelayGuards From(ClusterRedisOptions options, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.AskMaxPayloadBytes <= 0)
        {
            throw new ClusterConfigurationException(ClusterConfigurationReason.RedisOptionsInvalid, "ClusterRedisOptions.AskMaxPayloadBytes must be positive.");
        }

        if (options.AskMaxConcurrentRequests <= 0)
        {
            throw new ClusterConfigurationException(ClusterConfigurationReason.RedisOptionsInvalid, "ClusterRedisOptions.AskMaxConcurrentRequests must be positive.");
        }

        var authenticator = new AskAuthenticator(
            options.AskAuthenticationKey, options.AskAuthenticationPreviousKeys, options.AcceptUnauthenticatedAsks, options.AskAuthenticationMaxClockSkew, time);
        return new AskRelayGuards(authenticator, options.AskMaxPayloadBytes, options.AskMaxConcurrentRequests);
    }
}
