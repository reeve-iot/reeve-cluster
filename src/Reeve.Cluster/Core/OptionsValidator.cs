namespace Reeve.Cluster.Core;

internal enum OptionsViolation
{
    ReplicaIdMissing,

    ConnectionStringMissing,

    ReconcileTimeoutMissing,

    ProxyReadTimeoutMissing,

    ActionTimeBudgetMissing,

    NotPositive,

    DurationTooLong,

    RenewIntervalTooLong,

    StopBudgetTooShort,

    ApplyStallLimitTooShort,

    AckTimeoutTooShort,

    ReleaseGraceMismatch,

    HttpBoundExceeded,

    TargetNotPrimary,

    CommandPendingTtlTooShort,
}

internal sealed record OptionsProblem(OptionsViolation Rule, string Setting, string Message);

internal static class OptionsValidator
{
    public static readonly TimeSpan MaxTimerDuration = TimeSpan.FromMilliseconds(uint.MaxValue - 1d);

    public static readonly TimeSpan MaxCommandAge = TimeSpan.FromDays(3650);

    public static IReadOnlyList<OptionsProblem> Validate(ClusterOptions options, bool aspNetCoreInUse, IReadOnlyCollection<Owned.UnitKind>? commandKinds = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        var findings = new Findings();
        CheckRequired(options, aspNetCoreInUse, findings);
        CheckPositive(options, aspNetCoreInUse, findings);
        if (findings.PositivityFailed)
        {
            return findings.Problems;
        }

        CheckDurations(options, findings);
        if (findings.DurationTooLong)
        {
            return findings.Problems;
        }

        CheckRelations(options, aspNetCoreInUse, commandKinds, findings);
        return findings.Problems;
    }

    private static void CheckRequired(ClusterOptions options, bool aspNetCoreInUse, Findings findings)
    {
        if (string.IsNullOrWhiteSpace(options.ReplicaId))
        {
            findings.Add(OptionsViolation.ReplicaIdMissing, nameof(ClusterOptions.ReplicaId), "ReplicaId is required: the deployment names each replica (for example from a REPLICA_ID environment variable).");
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            findings.Add(OptionsViolation.ConnectionStringMissing, nameof(ClusterOptions.ConnectionString), "ConnectionString is required: the primary of the database that holds the reeve_cluster schema.");
        }
        else
        {
            var refusal = PrimaryTarget.Refusal(options.ConnectionString);
            if (refusal is not null)
            {
                findings.Add(OptionsViolation.TargetNotPrimary, nameof(ClusterOptions.ConnectionString), $"ConnectionString must name the primary: {refusal}.");
            }
        }

        if (options.ReconcileTimeout is null)
        {
            findings.Add(OptionsViolation.ReconcileTimeoutMissing, nameof(ClusterOptions.ReconcileTimeout), "ReconcileTimeout is required: the application bounds one reconciler attempt.");
        }

        if (aspNetCoreInUse)
        {
            if (options.ProxyReadTimeout is null)
            {
                findings.Add(OptionsViolation.ProxyReadTimeoutMissing, nameof(ClusterOptions.ProxyReadTimeout), "ProxyReadTimeout is required when the ASP.NET Core package is used: the shortest time any balancer or proxy waits for a response to start.");
            }

            if (options.ActionTimeBudget is null)
            {
                findings.Add(OptionsViolation.ActionTimeBudgetMissing, nameof(ClusterOptions.ActionTimeBudget), "ActionTimeBudget is required when the ASP.NET Core package is used: the longest an endpoint's own work takes.");
            }
        }
    }

    private static void CheckPositive(ClusterOptions options, bool aspNetCoreInUse, Findings findings)
    {
        findings.Positive(nameof(ClusterOptions.LeaseTtl), options.LeaseTtl);
        findings.Positive(nameof(ClusterOptions.SafetyMargin), options.SafetyMargin);
        findings.Positive(nameof(ClusterOptions.StopBudget), options.StopBudget);
        findings.Positive(nameof(ClusterOptions.RenewTimeout), options.RenewTimeout);
        findings.Positive(nameof(ClusterOptions.RenewInterval), options.RenewInterval);
        findings.Positive(nameof(ClusterOptions.ReconcileTimeout), options.ReconcileTimeout);
        findings.Positive(nameof(ClusterOptions.AckPollInterval), options.AckPollInterval);
        findings.Positive(nameof(ClusterOptions.ApplyPollInterval), options.ApplyPollInterval);
        findings.Positive(nameof(ClusterOptions.RetentionInterval), options.RetentionInterval);
        findings.Positive(nameof(ClusterOptions.ReplicationCheckInterval), options.ReplicationCheckInterval);
        findings.Positive(nameof(ClusterOptions.StatusReportInterval), options.StatusReportInterval);
        findings.Positive(nameof(ClusterOptions.ReadIndexTimeout), options.ReadIndexTimeout);
        findings.Positive(nameof(ClusterOptions.FencedTransactionTimeout), options.FencedTransactionTimeout);
        findings.Positive(nameof(ClusterOptions.PlacementInterval), options.PlacementInterval);
        findings.NotNegative(nameof(ClusterOptions.StabilisationWindow), options.StabilisationWindow);
        findings.Positive(nameof(ClusterOptions.OwnedRowRetention), options.OwnedRowRetention);
        findings.Positive(nameof(ClusterOptions.CommandPendingTtl), options.CommandPendingTtl);
        findings.Positive(nameof(ClusterOptions.CommandRetention), options.CommandRetention);
        findings.Positive(nameof(ClusterOptions.OnceRetention), options.OnceRetention);
        findings.Positive(nameof(ClusterOptions.CounterRetention), options.CounterRetention);
        findings.NotNegative(nameof(ClusterOptions.RejoinBackoff), options.RejoinBackoff);
        if (aspNetCoreInUse)
        {
            findings.Positive(nameof(ClusterOptions.ProxyReadTimeout), options.ProxyReadTimeout);
            findings.Positive(nameof(ClusterOptions.ActionTimeBudget), options.ActionTimeBudget);
        }

        findings.PositiveCount(nameof(ClusterOptions.HintLimit), options.HintLimit);
    }

    private static void CheckDurations(ClusterOptions options, Findings findings)
    {
        findings.AtMostCommandAge(nameof(ClusterOptions.CommandPendingTtl), options.CommandPendingTtl);
        findings.AtMostCommandAge(nameof(ClusterOptions.CommandRetention), options.CommandRetention);
        if (options.OnceRetention.HasValue)
        {
            findings.AtMostCommandAge(nameof(ClusterOptions.OnceRetention), options.OnceRetention.Value);
        }

        if (options.CounterRetention.HasValue)
        {
            findings.AtMostCommandAge(nameof(ClusterOptions.CounterRetention), options.CounterRetention.Value);
        }

        findings.AtMostTimerLimit(nameof(ClusterOptions.LeaseTtl), options.LeaseTtl);
        findings.AtMostTimerLimit(nameof(ClusterOptions.StopBudget), options.StopBudget);
        findings.AtMostTimerLimit(nameof(ClusterOptions.RenewTimeout), options.RenewTimeout);
        findings.AtMostTimerLimit(nameof(ClusterOptions.RenewInterval), options.RenewInterval);
        if (options.ReconcileTimeout.HasValue)
        {
            findings.AtMostTimerLimit(nameof(ClusterOptions.ReconcileTimeout), options.ReconcileTimeout.Value);
        }

        findings.AtMostTimerLimit(nameof(ClusterOptions.AckPollInterval), options.AckPollInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.ApplyPollInterval), options.ApplyPollInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.RetentionInterval), options.RetentionInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.ReplicationCheckInterval), options.ReplicationCheckInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.StatusReportInterval), options.StatusReportInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.ReadIndexTimeout), options.ReadIndexTimeout);
        findings.AtMostTimerLimit(nameof(ClusterOptions.FencedTransactionTimeout), options.FencedTransactionTimeout);
        findings.AtMostTimerLimit(nameof(ClusterOptions.PlacementInterval), options.PlacementInterval);
        findings.AtMostTimerLimit(nameof(ClusterOptions.StabilisationWindow), options.StabilisationWindow);
        findings.AtMostTimerLimit(nameof(ClusterOptions.RejoinBackoff), options.RejoinBackoff);

        if (options.ReconcileTimeout is null || options.ReconcileTimeout.Value <= MaxTimerDuration)
        {
            findings.AtMostTimerLimit(nameof(ClusterOptions.ApplyStallLimit), options.ApplyStallLimit);
        }

        if (!findings.DurationTooLong)
        {
            findings.AtMostTimerLimit(nameof(ClusterOptions.AckTimeout), options.AckTimeout);
        }
    }

    private static void CheckRelations(ClusterOptions options, bool aspNetCoreInUse, IReadOnlyCollection<Owned.UnitKind>? commandKinds, Findings findings)
    {
        CheckRenewBounds(options, findings);
        CheckReconcileBounds(options, findings);
        CheckReleaseGrace(options, findings);
        CheckCommandPendingTtl(options, commandKinds, findings);
        CheckHttpBound(options, aspNetCoreInUse, findings);
    }

    private static void CheckRenewBounds(ClusterOptions options, Findings findings)
    {
        if (options.RenewInterval > options.RenewIntervalLimit)
        {
            findings.Add(
                OptionsViolation.RenewIntervalTooLong,
                nameof(ClusterOptions.RenewInterval),
                $"RenewInterval {options.RenewInterval} must be at most (LeaseTtl {options.LeaseTtl} - SafetyMargin {options.SafetyMargin} - StopBudget {options.StopBudget} - RenewTimeout {options.RenewTimeout}) / 3 = {options.RenewIntervalLimit}.");
        }

        if (options.StopBudget * 2 <= options.SafetyMargin)
        {
            findings.Add(
                OptionsViolation.StopBudgetTooShort,
                nameof(ClusterOptions.StopBudget),
                $"StopBudget {options.StopBudget} must be more than SafetyMargin {options.SafetyMargin} / 2.");
        }
    }

    private static void CheckReconcileBounds(ClusterOptions options, Findings findings)
    {
        if (options.ReconcileTimeout.HasValue)
        {
            var reconcileTimeout = options.ReconcileTimeout.Value;
            if (options.ApplyStallLimit < 2 * reconcileTimeout)
            {
                findings.Add(
                    OptionsViolation.ApplyStallLimitTooShort,
                    nameof(ClusterOptions.ApplyStallLimit),
                    $"ApplyStallLimit {options.ApplyStallLimit} must be at least 2 x ReconcileTimeout {reconcileTimeout}.");
            }

            if (options.AckTimeout <= options.AckTimeoutRelationBound)
            {
                findings.Add(
                    OptionsViolation.AckTimeoutTooShort,
                    nameof(ClusterOptions.AckTimeout),
                    $"AckTimeout {options.AckTimeout} must be more than max(LeaseTtl {options.LeaseTtl}, ReconcileTimeout {reconcileTimeout} + ApplyStallLimit {options.ApplyStallLimit} + RenewTimeout {options.RenewTimeout}) + AckPollInterval {options.AckPollInterval} = {options.AckTimeoutRelationBound}.");
            }
        }
    }

    private static void CheckReleaseGrace(ClusterOptions options, Findings findings)
    {
        if (options.ReleaseGrace != options.ReleaseGraceRelationValue)
        {
            findings.Add(
                OptionsViolation.ReleaseGraceMismatch,
                nameof(ClusterOptions.ReleaseGrace),
                $"ReleaseGrace {options.ReleaseGrace} must equal 2 x StopBudget {options.StopBudget} + PlacementInterval {options.PlacementInterval} = {options.ReleaseGraceRelationValue}.");
        }
    }

    private static void CheckCommandPendingTtl(ClusterOptions options, IReadOnlyCollection<Owned.UnitKind>? commandKinds, Findings findings)
    {
        if (commandKinds is { Count: > 0 })
        {
            var binding = commandKinds
                .Select(k => (Kind: k.Kind, Needed: k.FailoverBound(options) + options.PlacementInterval))
                .MaxBy(k => k.Needed);
            if (options.CommandPendingTtl < binding.Needed)
            {
                findings.Add(
                    OptionsViolation.CommandPendingTtlTooShort,
                    nameof(ClusterOptions.CommandPendingTtl),
                    $"CommandPendingTtl {options.CommandPendingTtl} must be at least the failover bound of kind '{binding.Kind}' ({binding.Needed - options.PlacementInterval}) + PlacementInterval {options.PlacementInterval} = {binding.Needed}; set it to {binding.Needed} or more.");
            }
        }
    }

    private static void CheckHttpBound(ClusterOptions options, bool aspNetCoreInUse, Findings findings)
    {
        if (aspNetCoreInUse && options.ReconcileTimeout.HasValue && options.ProxyReadTimeout.HasValue && options.ActionTimeBudget.HasValue)
        {
            var proxy = options.ProxyReadTimeout.Value;
            var action = options.ActionTimeBudget.Value;
            var sum = options.ReadIndexTimeout + action + options.AckTimeout;
            if (sum >= proxy)
            {
                findings.Add(
                    OptionsViolation.HttpBoundExceeded,
                    nameof(ClusterOptions.ProxyReadTimeout),
                    $"ProxyReadTimeout {proxy} must exceed ReadIndexTimeout {options.ReadIndexTimeout} + ActionTimeBudget {action} + AckTimeout {options.AckTimeout} = {sum} (the HTTP bound), so a response starts before anything in front of the replica gives up.");
            }
        }
    }

    private sealed class Findings
    {
        public List<OptionsProblem> Problems { get; } = [];

        public bool PositivityFailed { get; private set; }

        public bool DurationTooLong { get; private set; }

        public void Add(OptionsViolation rule, string setting, string message) => Problems.Add(new OptionsProblem(rule, setting, message));

        public void Positive(string setting, TimeSpan? value)
        {
            if (value.HasValue && value.Value <= TimeSpan.Zero)
            {
                PositivityFailed = true;
                Add(OptionsViolation.NotPositive, setting, $"{setting} must be positive, not {value.Value}.");
            }
        }

        public void PositiveCount(string setting, int value)
        {
            if (value <= 0)
            {
                PositivityFailed = true;
                Add(OptionsViolation.NotPositive, setting, $"{setting} must be positive, not {value}.");
            }
        }

        public void NotNegative(string setting, TimeSpan value)
        {
            if (value < TimeSpan.Zero)
            {
                PositivityFailed = true;
                Add(OptionsViolation.NotPositive, setting, $"{setting} must not be negative, not {value}.");
            }
        }

        public void AtMostTimerLimit(string setting, TimeSpan value)
        {
            if (value > MaxTimerDuration)
            {
                DurationTooLong = true;
                Add(OptionsViolation.DurationTooLong, setting, $"{setting} must be at most {MaxTimerDuration} (the longest wait Task.Delay and the timers accept), not {value}.");
            }
        }

        public void AtMostCommandAge(string setting, TimeSpan value)
        {
            if (value > MaxCommandAge)
            {
                Add(OptionsViolation.DurationTooLong, setting, $"{setting} must be at most {MaxCommandAge} (the sweeps subtract it from the database's clock), not {value}.");
            }
        }
    }
}
