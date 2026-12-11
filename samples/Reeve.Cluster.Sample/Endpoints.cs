using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Reeve.Cluster.AspNetCore;

namespace Reeve.Cluster.Sample;

internal static class Endpoints
{
    public static void Map(WebApplication app, bool mixedFleet)
    {
        MapOperations(app);
        MapReads(app);
        MapWrites(app);
        app.MapHub<FlagHub>("/hubs/flags");
        if (mixedFleet)
        {
            MixedFleet.Map(app);
        }
    }

    private static void MapOperations(WebApplication app)
    {
        app.MapPost("/auth/sign-in", SignIn).AllowWhenFenced().SkipReadIndex();
        app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") }).AllowWhenFenced().SkipReadIndex();
        app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false }).AllowWhenFenced().SkipReadIndex();

        app.MapReeveClusterStatus("/status").RequireAuthorization();

        app.MapGet("/phase", Phase).AllowWhenFenced().SkipReadIndex();

        app.MapReeveClusterSkips("/ops/skips").RequireAuthorization();
    }

    private static void MapReads(WebApplication app)
    {
        app.MapGet("/flags/{name}", GetFlag);
        app.MapGet("/quotas/{tenant}", GetQuota);
        app.MapGet("/config", (IClusterScopeAccessor scopes) => ConfigView.Of(scopes));
    }

    private static void MapWrites(WebApplication app)
    {
        var writes = app.MapGroup("").AcknowledgeWrites();
        writes.MapPut("/flags/{name}", PutFlag);
        writes.MapPut("/quotas/{tenant}", PutQuota);
        writes.MapPost("/config", PostConfig);
        writes.MapPost("/flags/import", ImportFlags);
    }

    private static IResult SignIn(SignInRequest request, TokenService tokens, TimeProvider time) =>
        tokens.PasswordMatches(request.Password)
            ? Results.Ok(new { token = tokens.Issue(request.User, time.GetUtcNow().AddHours(1)) })
            : Results.Json(new { error = "invalid_credentials" }, statusCode: StatusCodes.Status401Unauthorized);

    private static async Task<IResult> Phase(HealthCheckService health, IOptions<ClusterOptions> options, CancellationToken cancellationToken)
    {
        var report = await health.CheckHealthAsync(check => check.Tags.Contains("ready"), cancellationToken);
        return Results.Ok(new
        {
            replicaId = options.Value.ReplicaId,
            phase = report.Entries.Values.Select(e => e.Data.TryGetValue("phase", out var phase) ? phase as string : null).FirstOrDefault(p => p is not null),
        });
    }

    private static IResult GetFlag(string name, IClusterScopeAccessor scopes) =>
        scopes.Current!.PinnedGeneration!.Get<FlagState>("flag").Flags.TryGetValue(name, out var enabled)
            ? Results.Ok(new { name, enabled })
            : Results.NotFound();

    private static IResult GetQuota(string tenant, IClusterScopeAccessor scopes) =>
        scopes.Current!.PinnedGeneration!.Get<QuotaState>("quota").Limits.TryGetValue(tenant, out var limit)
            ? Results.Ok(new { tenant, dailyLimit = limit })
            : Results.NotFound();

    private static async Task<IResult> PutFlag(string name, FlagBody body, string? hold, SampleDb db, CancellationToken cancellationToken)
    {
        await HoldAsync(db, hold, cancellationToken);
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await UpsertFlagAsync(db, name, body.Enabled, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return Results.Ok(new { name, enabled = body.Enabled });
    }

    private static async Task<IResult> PutQuota(string tenant, QuotaBody body, SampleDb db, CancellationToken cancellationToken)
    {
        await StageQuotaAsync(db, tenant, body.DailyLimit, cancellationToken);
        await db.SaveChangesAsync(cancellationToken);
        return Results.Ok(new { tenant, dailyLimit = body.DailyLimit });
    }

    private static async Task<IResult> PostConfig(ConfigChange change, SampleDb db, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        foreach (var (tenant, limit) in (change.Quotas ?? []).OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            await StageQuotaAsync(db, tenant, limit, cancellationToken);
        }

        foreach (var (name, value) in (change.Settings ?? []).OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            await StageSettingAsync(db, name, value, cancellationToken);
        }

        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return Results.Ok();
    }

    private static async Task<IResult> ImportFlags(FlagBody[] items, int? pauseMs, string? gate, string? hold, SampleDb db, CancellationToken cancellationToken)
    {
        await HoldAsync(db, hold, cancellationToken);
        foreach (var (item, index) in items.Select((item, index) => (item, index)))
        {
            if (index > 0)
            {
                await PauseBetweenImportsAsync(db, pauseMs, gate, cancellationToken);
            }

            await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
            await UpsertFlagAsync(db, item.Name ?? throw new BadHttpRequestException("name is required"), item.Enabled, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }

        return Results.Ok(new { imported = items.Length });
    }

    private static async Task PauseBetweenImportsAsync(SampleDb db, int? pauseMs, string? gate, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrEmpty(gate))
        {
            await WaitForFlagAsync(db, gate, TimeSpan.FromMilliseconds(Math.Min(pauseMs ?? 60_000, 60_000)), cancellationToken);
        }
        else if (pauseMs is > 0)
        {
            await Task.Delay(Math.Min(pauseMs.Value, 60_000), cancellationToken);
        }
    }

    private static async Task StageQuotaAsync(SampleDb db, string tenant, int dailyLimit, CancellationToken cancellationToken)
    {
        var quota = await db.Quotas.FindAsync([tenant], cancellationToken);
        if (quota is null)
        {
            db.Quotas.Add(new Quota { Tenant = tenant, DailyLimit = dailyLimit });
        }
        else
        {
            quota.DailyLimit = dailyLimit;
        }
    }

    private static async Task StageSettingAsync(SampleDb db, string name, int value, CancellationToken cancellationToken)
    {
        var setting = await db.Settings.FindAsync([name], cancellationToken);
        if (setting is null)
        {
            db.Settings.Add(new Setting { Name = name, Value = value });
        }
        else
        {
            setting.Value = value;
        }
    }

    private static async Task HoldAsync(SampleDb db, string? hold, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(hold))
        {
            return;
        }

        Console.WriteLine($"harness: hold {hold}");
        await WaitForFlagAsync(db, hold, TimeSpan.FromMinutes(1), cancellationToken);
    }

    private static async Task WaitForFlagAsync(SampleDb db, string name, TimeSpan max, CancellationToken cancellationToken)
    {
        var until = DateTime.UtcNow + max;
        while (DateTime.UtcNow < until && !await db.Flags.AsNoTracking().AnyAsync(flag => flag.Name == name, cancellationToken))
        {
            await Task.Delay(50, cancellationToken);
        }
    }

    private static async Task UpsertFlagAsync(SampleDb db, string name, bool enabled, CancellationToken cancellationToken)
    {
        var flag = await db.Flags.FindAsync([name], cancellationToken);
        if (flag is null)
        {
            db.Flags.Add(new Flag { Name = name, Enabled = enabled });
        }
        else
        {
            flag.Enabled = enabled;
        }

        await db.SaveChangesAsync(cancellationToken);
    }
}
