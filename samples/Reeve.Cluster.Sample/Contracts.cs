namespace Reeve.Cluster.Sample;

public sealed record SignInRequest(string User, string Password);

public sealed record FlagBody(bool Enabled, string? Name = null);

public sealed record QuotaBody(int DailyLimit);

public sealed record ConfigChange(Dictionary<string, int>? Quotas, Dictionary<string, int>? Settings);

public sealed record ConfigView(IReadOnlyDictionary<string, int> Quotas, IReadOnlyDictionary<string, int> Settings)
{
    public static ConfigView Of(IClusterScopeAccessor scopes)
    {
        var generation = scopes.Current!.PinnedGeneration!;
        return new ConfigView(generation.Get<QuotaState>("quota").Limits, generation.Get<SettingState>("setting").Values);
    }
}
