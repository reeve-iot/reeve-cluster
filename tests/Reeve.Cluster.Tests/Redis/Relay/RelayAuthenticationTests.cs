using System.Collections.Concurrent;
using Microsoft.Extensions.Time.Testing;
using Reeve.Cluster;
using Reeve.Cluster.Ask;
using Reeve.Cluster.Redis;
using Reeve.Cluster.Redis.Relay;

namespace Unit.Redis.Relay;

public sealed class RelayAuthenticationTests
{
    private static readonly byte[] Key = [.. Enumerable.Range(1, 32).Select(i => (byte)i)];

    private static readonly byte[] OtherKey = [.. Enumerable.Range(101, 32).Select(i => (byte)i)];

    private static readonly TimeSpan Quiet = TimeSpan.FromMilliseconds(300);

    private static AskRelayGuards Keyed(byte[]? key = null, bool acceptUnauthenticated = false, int maxPayload = AskRelayGuards.DefaultMaxPayloadBytes, int concurrency = AskRelayGuards.DefaultMaxConcurrentRequests, byte[][]? previous = null) =>
        new(new AskAuthenticator(key ?? Key, previous, acceptUnauthenticated, TimeSpan.FromSeconds(30), TimeProvider.System), maxPayload, concurrency);

    private static AskRelayGuards Unkeyed(int maxPayload = AskRelayGuards.DefaultMaxPayloadBytes, int concurrency = AskRelayGuards.DefaultMaxConcurrentRequests) =>
        new(AskAuthenticator.None, maxPayload, concurrency);

    private static ConcurrentQueue<byte[]> Sniff(RelayRig rig)
    {
        var seen = new ConcurrentQueue<byte[]>();
        rig.Wire.SubscribeAsync(rig.TargetChannel, seen.Enqueue, CancellationToken.None).GetAwaiter().GetResult();
        return seen;
    }

    private static async Task ForgeRequestAsync(RelayRig rig, byte[]? message = null, Guid? id = null)
    {
        var requestId = id ?? Guid.NewGuid();
        await rig.Wire.WriteAsync(AskAddress.Record(requestId), AskCellCodec.Encode(AskCell.Pending), TimeSpan.FromSeconds(30), CancellationToken.None);
        await rig.Wire.PublishAsync(
            rig.TargetChannel,
            message ?? new AskRequestMessage(requestId, Guid.NewGuid(), TimeSpan.FromSeconds(10), new AskDelivery(null, null, null, new byte[] { 7 })).Encode(),
            CancellationToken.None);
    }

    [Fact]
    public async Task Keyed_replicas_seal_the_request_and_the_answer_and_the_ask_is_answered()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(), callerGuards: Keyed());
        var wire = Sniff(rig);
        await rig.StartAsync();

        var outcome = await rig.AskTargetAsync([1, 2, 3]);

        Assert.Equal(DeliveryKind.Answered, outcome.Kind);
        Assert.Equal(new byte[] { 1, 2, 3 }, outcome.Answer!.Response.ToArray());
        Assert.Equal(AskAuthenticator.SealedVersion, Assert.Single(wire)[0]);
        Assert.True(rig.Target.Authenticated);
    }

    [Fact]
    public async Task A_keyed_target_runs_no_handler_for_an_unauthenticated_request_written_straight_to_redis()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed());
        await rig.StartAsync();

        await ForgeRequestAsync(rig);
        await Task.Delay(Quiet);

        Assert.Equal((0, 0), (inbound.Reserved, inbound.Started));
    }

    [Fact]
    public async Task A_request_sealed_with_another_key_runs_no_handler()
    {
        var inbound = ReservingInbound.Echoing();
        var clock = new FakeTimeProvider();
        await using var rig = new RelayRig(inbound, time: clock, targetGuards: Keyed(), callerGuards: Keyed(OtherKey));
        await rig.StartAsync();

        var outcome = await rig.AskUntilTheWindowEndsAsync(clock, targetSettled: () => rig.Wire.Commands.Contains("Publish"));

        Assert.Equal(DeliveryKind.NotTaken, outcome.Kind);
        Assert.Equal(0, inbound.Started);
    }

    [Fact]
    public async Task A_caller_that_does_not_verify_the_answering_key_never_reports_the_answer()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(OtherKey, previous: [Key]), callerGuards: Keyed(Key));
        await rig.StartAsync();

        var outcome = await rig.AskTargetAsync(timeout: TimeSpan.FromSeconds(1));

        Assert.Equal((DeliveryKind.TakenUnanswered, 1), (outcome.Kind, inbound.Started));
    }

    [Fact]
    public async Task Mid_rotation_a_replica_signing_with_the_new_key_and_one_still_signing_with_the_old_hear_each_other()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(OtherKey, previous: [Key]), callerGuards: Keyed(Key, previous: [OtherKey]));
        await rig.StartAsync();

        var outcome = await rig.AskTargetAsync();

        Assert.Equal(DeliveryKind.Answered, outcome.Kind);
    }

    [Fact]
    public async Task A_captured_request_replayed_later_runs_no_second_handler()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(), callerGuards: Keyed());
        var wire = Sniff(rig);
        await rig.StartAsync();
        Assert.Equal(DeliveryKind.Answered, (await rig.AskTargetAsync()).Kind);
        var captured = Assert.Single(wire);
        var id = AskRequestMessage.IdOf([AskCellCodec.Version, .. captured.AsSpan(1)])!.Value;

        await ForgeRequestAsync(rig, captured, id);
        await Task.Delay(Quiet);

        Assert.Equal(1, inbound.Started);
        Assert.Equal((byte)'P', rig.Wire.Peek(AskAddress.Record(id))![1]);
    }

    [Fact]
    public async Task A_sealed_request_republished_to_another_process_is_refused_there()
    {
        var inbound = ReservingInbound.Echoing();
        var other = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(), callerGuards: Keyed());
        var wire = Sniff(rig);
        var otherIdentity = new Reeve.Cluster.Membership.MemberIdentity(Guid.NewGuid(), "1.0.0", Reeve.Cluster.Membership.MemberIdentity.CurrentProtocol, []);
        await using var third = rig.Relay("c", otherIdentity, other, guards: Keyed());
        third.Start();
        await rig.StartAsync();
        await third.Subscribed.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(DeliveryKind.Answered, (await rig.AskTargetAsync()).Kind);
        var captured = Assert.Single(wire);
        var id = AskRequestMessage.IdOf([AskCellCodec.Version, .. captured.AsSpan(1)])!.Value;

        await rig.Wire.WriteAsync(AskAddress.Record(id), AskCellCodec.Encode(AskCell.Pending), TimeSpan.FromSeconds(30), CancellationToken.None);
        await rig.Wire.PublishAsync(AskAddress.RequestChannel("c", otherIdentity.ProcessId), captured, CancellationToken.None);
        await Task.Delay(Quiet);

        Assert.Equal(0, other.Started);
    }

    [Fact]
    public async Task A_forged_answer_record_is_never_reported_to_a_keyed_caller()
    {
        var release = new TaskCompletionSource<AskAnswer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var inbound = ReservingInbound.Handling((_, _) => release.Task);
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(), callerGuards: Keyed());
        await rig.StartAsync();

        var asking = rig.AskTargetAsync(timeout: TimeSpan.FromSeconds(2));
        await RelayRig.SettledAsync(() => inbound.Started == 1);
        var record = Assert.Single(rig.Wire.Records());
        var forged = AskCellCodec.Encode(AskCell.Answered(new AskAnswer(AskAnswerKind.Response, new byte[] { 66 }, null)));
        await rig.Wire.WriteAsync(record, forged, TimeSpan.FromSeconds(30), CancellationToken.None);
        await rig.Wire.PublishAsync(AskAddress.ReplyChannel(rig.CallerIdentity.ProcessId), Guid.Parse(record["ask:c:".Length..]).ToByteArray(), CancellationToken.None);

        var outcome = await asking.WaitAsync(TimeSpan.FromSeconds(10));
        release.TrySetResult(new AskAnswer(AskAnswerKind.Response, default, null));

        Assert.NotEqual(DeliveryKind.Answered, outcome.Kind);
        Assert.Equal(DeliveryKind.TakenUnanswered, outcome.Kind);
    }

    [Fact]
    public async Task An_answer_record_sealed_for_another_request_is_not_reported()
    {
        var release = new TaskCompletionSource<AskAnswer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var inbound = ReservingInbound.Handling((_, _) => release.Task);
        await using var rig = new RelayRig(inbound, targetGuards: Keyed(), callerGuards: Keyed());
        await rig.StartAsync();

        var asking = rig.AskTargetAsync(timeout: TimeSpan.FromSeconds(2));
        await RelayRig.SettledAsync(() => inbound.Started == 1);
        var record = Assert.Single(rig.Wire.Records());
        var authenticator = Keyed().Authenticator;
        var elsewhere = authenticator.Seal('c', rig.TargetChannel, Guid.NewGuid(), AskCellCodec.Encode(AskCell.Answered(new AskAnswer(AskAnswerKind.Response, new byte[] { 66 }, null))));
        await rig.Wire.WriteAsync(record, elsewhere, TimeSpan.FromSeconds(30), CancellationToken.None);

        var outcome = await asking.WaitAsync(TimeSpan.FromSeconds(10));
        release.TrySetResult(new AskAnswer(AskAnswerKind.Response, default, null));

        Assert.Equal(DeliveryKind.TakenUnanswered, outcome.Kind);
    }

    [Fact]
    public async Task During_a_rollout_an_unkeyed_target_takes_a_sealed_request_and_a_keyed_one_accepting_unauthenticated_takes_a_plain_one()
    {
        var unkeyedTarget = ReservingInbound.Echoing();
        await using (var first = new RelayRig(unkeyedTarget, callerGuards: Keyed(acceptUnauthenticated: true)))
        {
            await first.StartAsync();
            Assert.Equal(DeliveryKind.Answered, (await first.AskTargetAsync()).Kind);
        }

        var lenientTarget = ReservingInbound.Echoing();
        await using var second = new RelayRig(lenientTarget, targetGuards: Keyed(acceptUnauthenticated: true));
        await second.StartAsync();
        Assert.Equal(DeliveryKind.Answered, (await second.AskTargetAsync()).Kind);
    }

    [Fact]
    public async Task A_payload_over_the_limit_is_not_sent()
    {
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, callerGuards: Unkeyed(maxPayload: 8));
        await rig.StartAsync();

        var outcome = await rig.AskTargetAsync(new byte[9]);

        Assert.Equal(DeliveryKind.NotTaken, outcome.Kind);
        Assert.DoesNotContain("Publish", rig.Wire.Commands);
        Assert.Empty(rig.Wire.Records());
    }

    [Fact]
    public async Task An_inbound_request_over_the_limit_runs_no_handler()
    {
        var clock = new FakeTimeProvider();
        var inbound = ReservingInbound.Echoing();
        await using var rig = new RelayRig(inbound, time: clock, targetGuards: Unkeyed(maxPayload: 8));
        await rig.StartAsync();

        var outcome = await rig.AskUntilTheWindowEndsAsync(
            clock, targetSettled: () => rig.Wire.Commands.Contains("Publish"), payload: new byte[9]);

        Assert.Equal(DeliveryKind.NotTaken, outcome.Kind);
        Assert.Equal(0, inbound.Reserved);
    }

    [Fact]
    public async Task An_answer_over_the_limit_reaches_the_caller_as_a_handler_error()
    {
        var inbound = ReservingInbound.Handling((_, _) => Task.FromResult(new AskAnswer(AskAnswerKind.Response, new byte[9], null)));
        await using var rig = new RelayRig(inbound, targetGuards: Unkeyed(maxPayload: 8));
        await rig.StartAsync();

        var outcome = await rig.AskTargetAsync([1]);

        Assert.Equal(DeliveryKind.Answered, outcome.Kind);
        Assert.Equal(AskAnswerKind.HandlerError, outcome.Answer!.Kind);
    }

    [Fact]
    public async Task A_request_arriving_while_every_slot_is_busy_is_not_taken()
    {
        var release = new TaskCompletionSource<AskAnswer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var inbound = ReservingInbound.Handling((_, _) => release.Task);
        var clock = new FakeTimeProvider();
        await using var rig = new RelayRig(inbound, time: clock, targetGuards: Unkeyed(concurrency: 1));
        await rig.StartAsync();

        var first = rig.AskTargetAsync(timeout: RelayRig.Patience);
        await RelayRig.SettledAsync(() => inbound.Started == 1);
        Assert.Equal(1, rig.Target.InFlight);

        var second = await rig.AskUntilTheWindowEndsAsync(clock, targetSettled: () => rig.Wire.Commands.Count(c => c == "Publish") == 2);
        release.TrySetResult(new AskAnswer(AskAnswerKind.Response, new byte[] { 1 }, null));

        Assert.Equal(DeliveryKind.NotTaken, second.Kind);
        Assert.Equal(DeliveryKind.Answered, (await first.WaitAsync(TimeSpan.FromSeconds(10))).Kind);
        Assert.Equal(1, inbound.Started);
        await RelayRig.SettledAsync(() => rig.Target.InFlight == 0);
        Assert.Equal(DeliveryKind.Answered, (await rig.AskTargetAsync()).Kind);
    }
}

public sealed class AskAuthenticatorTests
{
    private static readonly byte[] Key = [.. Enumerable.Range(1, 32).Select(i => (byte)i)];

    private static byte[] Request(Guid id) =>
        new AskRequestMessage(id, Guid.NewGuid(), TimeSpan.FromSeconds(5), new AskDelivery("kind", "key", 3, new byte[] { 1, 2 })).Encode();

    [Fact]
    public void A_sealed_request_opens_once_and_a_replay_of_it_is_refused()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var auth = new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), clock);
        var id = Guid.NewGuid();
        var plain = Request(id);
        var sealedBytes = auth.Seal('q', "ask:q:p:b", id, plain);

        var first = auth.OpenRequest("ask:q:p:b", sealedBytes, AskRequestMessage.IdOf);
        var again = auth.OpenRequest("ask:q:p:b", sealedBytes, AskRequestMessage.IdOf);

        Assert.Equal(AskOpen.Verified, first.Verdict);
        Assert.Equal(plain, first.Body);
        Assert.Equal(AskOpen.Replayed, again.Verdict);
    }

    [Theory]
    [InlineData(-31)]
    [InlineData(31)]
    public void A_request_issued_outside_the_skew_is_stale(int seconds)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var auth = new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), clock);
        var id = Guid.NewGuid();
        var sealedBytes = auth.Seal('q', "c", id, Request(id));

        clock.Advance(TimeSpan.FromSeconds(Math.Abs(seconds)));
        var opened = seconds > 0
            ? auth.OpenRequest("c", sealedBytes, AskRequestMessage.IdOf)
            : new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), new FakeTimeProvider(clock.GetUtcNow() - TimeSpan.FromSeconds(62))).OpenRequest("c", sealedBytes, AskRequestMessage.IdOf);

        Assert.Equal(AskOpen.Stale, opened.Verdict);
    }

    [Fact]
    public void Any_flipped_bit_of_a_sealed_request_is_refused_as_forged()
    {
        var auth = new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), TimeProvider.System);
        var id = Guid.NewGuid();
        var sealedBytes = auth.Seal('q', "c", id, Request(id));

        for (var i = 18; i < sealedBytes.Length; i++)
        {
            var tampered = sealedBytes.ToArray();
            tampered[i] ^= 0x01;
            Assert.Equal(AskOpen.Forged, auth.OpenRequest("c", tampered, AskRequestMessage.IdOf).Verdict);
        }

        Assert.Equal(AskOpen.Forged, auth.OpenRequest("other", sealedBytes, AskRequestMessage.IdOf).Verdict);
    }

    [Fact]
    public void A_keyed_authenticator_refuses_a_plain_request_unless_told_to_accept_it()
    {
        var id = Guid.NewGuid();
        var plain = Request(id);

        Assert.Equal(AskOpen.Forged, new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), TimeProvider.System).OpenRequest("c", plain, AskRequestMessage.IdOf).Verdict);
        Assert.Equal(AskOpen.Unauthenticated, new AskAuthenticator(Key, null, true, TimeSpan.FromSeconds(30), TimeProvider.System).OpenRequest("c", plain, AskRequestMessage.IdOf).Verdict);
        Assert.Equal(AskOpen.Unauthenticated, AskAuthenticator.None.OpenRequest("c", plain, AskRequestMessage.IdOf).Verdict);
    }

    [Fact]
    public void A_record_verifies_only_for_its_request_and_channel_and_not_before_the_call()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var auth = new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), clock);
        var id = Guid.NewGuid();
        var cell = AskCellCodec.Encode(AskCell.Declined(DeclineReason.Stopping));
        var sealedBytes = auth.Seal('c', "c", id, cell);

        Assert.Equal(AskOpen.Verified, auth.OpenRecord("c", id, sealedBytes, clock.GetUtcNow()).Verdict);
        Assert.Equal(cell, auth.OpenRecord("c", id, sealedBytes, clock.GetUtcNow()).Body);
        Assert.Equal(AskOpen.Forged, auth.OpenRecord("c", Guid.NewGuid(), sealedBytes, clock.GetUtcNow()).Verdict);
        Assert.Equal(AskOpen.Forged, auth.OpenRecord("d", id, sealedBytes, clock.GetUtcNow()).Verdict);
        Assert.Equal(AskOpen.Stale, auth.OpenRecord("c", id, sealedBytes, clock.GetUtcNow() + TimeSpan.FromMinutes(5)).Verdict);
        Assert.Equal(AskOpen.Forged, auth.OpenRequest("c", sealedBytes, _ => id).Verdict);
    }

    [Fact]
    public void Remembered_ids_are_swept_after_twice_the_skew()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var auth = new AskAuthenticator(Key, null, false, TimeSpan.FromSeconds(30), clock);
        for (var i = 0; i < 10; i++)
        {
            var id = Guid.NewGuid();
            Assert.True(auth.OpenRequest("c", auth.Seal('q', "c", id, Request(id)), AskRequestMessage.IdOf).Accepted);
        }

        clock.Advance(TimeSpan.FromSeconds(61));
        var last = Guid.NewGuid();
        Assert.True(auth.OpenRequest("c", auth.Seal('q', "c", last, Request(last)), AskRequestMessage.IdOf).Accepted);

        Assert.Equal(1, auth.Remembered);
    }

    [Fact]
    public void The_options_refuse_a_short_key_a_previous_key_alone_and_non_positive_limits()
    {
        Assert.Equal(
            ClusterConfigurationReason.RedisOptionsInvalid,
            Assert.Throws<ClusterConfigurationException>(() => AskRelayGuards.From(new ClusterRedisOptions { AskAuthenticationKey = new byte[16] }, TimeProvider.System)).Reason);
        var previousAlone = new ClusterRedisOptions();
        previousAlone.AskAuthenticationPreviousKeys.Add(Key);
        Assert.Throws<ClusterConfigurationException>(() => AskRelayGuards.From(previousAlone, TimeProvider.System));
        Assert.Throws<ClusterConfigurationException>(() => AskRelayGuards.From(new ClusterRedisOptions { AskMaxPayloadBytes = 0 }, TimeProvider.System));
        Assert.Throws<ClusterConfigurationException>(() => AskRelayGuards.From(new ClusterRedisOptions { AskMaxConcurrentRequests = 0 }, TimeProvider.System));
        Assert.Throws<ClusterConfigurationException>(() => AskRelayGuards.From(new ClusterRedisOptions { AskAuthenticationKey = Key, AskAuthenticationMaxClockSkew = TimeSpan.Zero }, TimeProvider.System));

        var guards = AskRelayGuards.From(new ClusterRedisOptions { AskAuthenticationKey = Key }, TimeProvider.System);
        Assert.True(guards.Authenticator.Enabled);
        Assert.False(guards.Authenticator.AcceptsUnauthenticated);
        Assert.False(AskRelayGuards.From(new ClusterRedisOptions(), TimeProvider.System).Authenticator.Enabled);
    }
}
