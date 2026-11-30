using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Reeve.Cluster.Ask;

namespace Reeve.Cluster.Redis.Relay;

/// <summary>Where a record was sent and the earliest time its outcome may have been issued.</summary>
internal readonly record struct RecordScope(string Channel, DateTimeOffset NotBefore);

internal sealed class AskCells(IAskWire wire, TimeSpan margin, ILogger logger, AskRelayGuards guards)
{
    private const int Attempts = 4;

    private readonly ConcurrentDictionary<Guid, bool> warned = new();

    public AskCells(IAskWire wire, TimeSpan margin, ILogger logger)
        : this(wire, margin, logger, AskRelayGuards.Default)
    {
    }

    public async Task<SubmitEnd> SubmitAsync(Guid id, TimeSpan timeToLive, string channel, byte[] message, CancellationToken cancellationToken)
    {
        try
        {
            await wire.WriteAsync(AskAddress.Record(id), AskCellCodec.Encode(AskCell.Pending), timeToLive, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Writing the record of an Ask request failed; nothing was published.");
            return SubmitEnd.NeverSent;
        }

        try
        {
            await wire.PublishAsync(channel, message, cancellationToken).ConfigureAwait(false);
            return SubmitEnd.Submitted;
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Publishing an Ask request failed.");
            return AskFault.ClassifySubmit(exception);
        }
    }

    public async Task<(AskCell? Cell, bool Read)> ReadAsync(Guid id, RecordScope scope, CancellationToken cancellationToken)
    {
        try
        {
            var record = await wire.ReadAsync(AskAddress.Record(id), cancellationToken).ConfigureAwait(false);
            return (Decode(id, scope, record.Value), true);
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Reading an Ask record failed.");
            return (null, false);
        }
    }

    public async Task<Withdrawal?> WithdrawAsync(Guid id, RecordScope scope, CancellationToken cancellationToken)
    {
        var name = AskAddress.Record(id);
        try
        {
            for (var attempt = 0; attempt < Attempts; attempt++)
            {
                var record = await wire.ReadAsync(name, cancellationToken).ConfigureAwait(false);
                var cell = Decode(id, scope, record.Value);
                var withdrawal = AskCellRules.Withdraw(cell);
                if (cell is not { Kind: AskCellKind.Pending })
                {
                    return withdrawal;
                }

                if (await wire.ReplaceAsync(name, record.Value!, AskCellCodec.Encode(AskCell.Withdrawn), record.TimeToLive ?? margin, cancellationToken).ConfigureAwait(false))
                {
                    return withdrawal;
                }
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Withdrawing an Ask request failed.");
        }

        return null;
    }

    public async Task<TakeEnd> TakeAsync(Guid id, RecordScope scope, CancellationToken cancellationToken)
    {
        var name = AskAddress.Record(id);
        try
        {
            for (var attempt = 0; attempt < Attempts; attempt++)
            {
                var record = await wire.ReadAsync(name, cancellationToken).ConfigureAwait(false);
                var cell = Decode(id, scope, record.Value);
                switch (AskCellRules.Take(cell, record.TimeToLive, margin))
                {
                    case TakeVerdict.NotPending:
                        return TakeEnd.NotPending;
                    case TakeVerdict.TooLate:
                        return TakeEnd.TooLate;
                }

                if (await wire.ReplaceAsync(name, record.Value!, AskCellCodec.Encode(AskCell.Taken), record.TimeToLive ?? margin, cancellationToken).ConfigureAwait(false))
                {
                    return TakeEnd.Written;
                }
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Writing the receipt of an Ask request failed.");
        }

        return TakeEnd.Fault;
    }

    public async Task<bool> DeclineAsync(Guid id, RecordScope scope, DeclineReason reason, CancellationToken cancellationToken)
    {
        var name = AskAddress.Record(id);
        try
        {
            for (var attempt = 0; attempt < Attempts; attempt++)
            {
                var record = await wire.ReadAsync(name, cancellationToken).ConfigureAwait(false);
                var cell = Decode(id, scope, record.Value);
                if (!AskCellRules.CanDecline(cell))
                {
                    return false;
                }

                if (await wire.ReplaceAsync(name, record.Value!, Seal(id, scope, AskCell.Declined(reason)), record.TimeToLive ?? margin, cancellationToken).ConfigureAwait(false))
                {
                    return true;
                }
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Writing the decline of an Ask request failed.");
        }

        return false;
    }

    public async Task<AnswerEnd> AnswerAsync(Guid id, RecordScope scope, AskAnswer answer, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(answer);
        var name = AskAddress.Record(id);
        answer = Bounded(answer);
        try
        {
            for (var attempt = 0; attempt < Attempts; attempt++)
            {
                var record = await wire.ReadAsync(name, cancellationToken).ConfigureAwait(false);
                var cell = Decode(id, scope, record.Value);
                if (!AskCellRules.CanAnswer(cell))
                {
                    return AnswerEnd.Refused;
                }

                if (await wire.ReplaceAsync(name, record.Value!, Seal(id, scope, AskCell.Answered(answer)), record.TimeToLive ?? margin, cancellationToken).ConfigureAwait(false))
                {
                    return AnswerEnd.Written;
                }
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Writing the answer of an Ask request failed.");
        }

        return AnswerEnd.Fault;
    }

    public void Forget(Guid id)
    {
        warned.TryRemove(id, out _);
        try
        {
            wire.Delete(AskAddress.Record(id));
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            logger.LogDebug(exception, "Deleting an Ask record failed.");
        }
    }

    private byte[] Seal(Guid id, RecordScope scope, AskCell cell) =>
        guards.Authenticator.Seal('c', scope.Channel, id, AskCellCodec.Encode(cell));

    private AskAnswer Bounded(AskAnswer answer)
    {
        if (answer.Response.Length > guards.MaxPayloadBytes)
        {
            logger.LogWarning(
                "An Ask handler's answer of {Bytes} bytes exceeds ClusterRedisOptions.AskMaxPayloadBytes ({Max}); the caller gets a HandlerError instead.",
                answer.Response.Length,
                guards.MaxPayloadBytes);
            return new AskAnswer(AskAnswerKind.HandlerError, default, $"The answer exceeds the relay's limit of {guards.MaxPayloadBytes} bytes.");
        }

        return answer.Error is { Length: > AskRelayGuards.MaxErrorChars } error
            ? answer with { Error = error[..AskRelayGuards.MaxErrorChars] }
            : answer;
    }

    /// <summary>
    /// Reads a record. The coordination states (pending, taken, withdrawn) are never sealed: a writer of Redis can always
    /// delete or overwrite a record, which ends the call <c>NotTaken</c> or <c>TakenUnanswered</c> and starts no handler.
    /// An answer or a decline is an outcome the caller reports, so with a key it is read only when its tag verifies.
    /// </summary>
    private AskCell? Decode(Guid id, RecordScope scope, byte[]? value)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Length > guards.MaxMessageBytes)
        {
            Reject(id, $"it has {value.Length} bytes, more than the relay reads");
            return null;
        }

        if (value.Length > 0 && value[0] == AskAuthenticator.SealedVersion)
        {
            var opened = guards.Authenticator.OpenRecord(scope.Channel, id, value, scope.NotBefore);
            if (!opened.Accepted)
            {
                Reject(id, opened.Verdict.ToString());
                return null;
            }

            var cell = AskCellCodec.Decode(opened.Body!);
            return cell is { Kind: AskCellKind.Answered or AskCellKind.Declined } ? cell : null;
        }

        var plain = AskCellCodec.Decode(value);
        if (plain is { Kind: AskCellKind.Answered or AskCellKind.Declined } && !guards.Authenticator.AcceptsUnauthenticated)
        {
            Reject(id, "it is not authenticated");
            return null;
        }

        return plain;
    }

    private void Reject(Guid id, string why)
    {
        if (warned.TryAdd(id, true))
        {
            logger.LogWarning("The record of Ask request {RequestId} was ignored: {Why}. Something other than a replica of this cluster wrote it.", id, why);
        }
    }
}
