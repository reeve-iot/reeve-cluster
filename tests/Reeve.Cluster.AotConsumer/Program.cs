using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Reeve.Cluster;
using Reeve.Cluster.AotConsumer;
using Reeve.Cluster.AotConsumer.Unguarded;

var connectionString = Environment.GetEnvironmentVariable("REEVE_AOT_DATABASE") ?? Consumer.DesignTimeConnectionString;
var failures = 0;

void Expect(bool holds, string what)
{
    Console.WriteLine($"{(holds ? "ok  " : "FAIL")} {what}");
    failures += holds ? 0 : 1;
}

var host = Consumer.Build(connectionString, capture: true);
var runner = host.Services.GetRequiredService<IClusterMigrationRunner>();
var first = await runner.MigrateAsync();
var second = await runner.MigrateAsync();
Expect(first.AppliedMigrations.Count > 0 && first.LastMigration == first.AppliedMigrations[^1], $"the migrations ran: {string.Join(", ", first.AppliedMigrations)}");
Expect(second.AppliedMigrations.Count == 0 && second.LastMigration == first.LastMigration, "a second run applied nothing");

await Consumer.ExecuteAsync(connectionString, "CREATE TABLE public.setting (name text PRIMARY KEY, value text NOT NULL, note text NULL); CREATE TABLE public.flag (name text PRIMARY KEY, enabled boolean NOT NULL); INSERT INTO public.flag VALUES ('f', false)");
await host.StartAsync();
await Consumer.UntilServingAsync(host.Services);
Expect(true, "the start checks passed and the replica serves");

await using (var scope = host.Services.CreateAsyncScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AotDb>();
    db.Settings.Add(new Setting { Name = "a", Value = "1" });
    await db.SaveChangesAsync();
    var saved = await db.Settings.AsNoTracking().SingleAsync(s => s.Name == "a");
    Expect(saved.Value == "1", "a precompiled query reads the saved row");
    Expect(await Consumer.CountAsync(connectionString, "SELECT count(*) FROM reeve_cluster.change_log WHERE aggregate_type = 'setting'") == 1,
        "the save appended its change-log entry");

    Expect(await db.Settings.Where(s => s.Name == "a").ExecuteUpdateAsync(u => u.SetProperty(s => s.Note, "n")) == 1,
        "the guard passed an update of an uncounted column");
    Expect(await db.Settings.Where(s => s.Name == "a").AppendedToChangeLog().ExecuteUpdateAsync(u => u.SetProperty(s => s.Value, "2")) == 1,
        "a marked update of a counted column ran");
#if UNMARKED_BULK
    await db.Settings.Where(s => s.Name == "a").ExecuteUpdateAsync(u => u.SetProperty(s => s.Value, "3"));
#endif

    var flags = new FlagQueries(scope.ServiceProvider.GetRequiredService<UnguardedDb>());
    var refused = false;
    try
    {
        await flags.ToggleAsync();
    }
    catch (InvalidOperationException e) when (e.Message.Contains("never checked", StringComparison.Ordinal))
    {
        refused = true;
    }

    Expect(refused, "an update precompiled without the guard was refused when it ran");
    Expect(!await flags.EnabledAsync(), "the refused update changed nothing");
    Expect((await db.Settings.AsNoTracking().SingleAsync(s => s.Name == "a")).Value == "2", "the marked update wrote its value");
}

await host.StopAsync();
host.Dispose();

using (var uncaptured = Consumer.Build(connectionString, capture: false))
{
    ClusterConfigurationReason? reason = null;
    try
    {
        await uncaptured.StartAsync();
        await uncaptured.StopAsync();
    }
    catch (ClusterConfigurationException e)
    {
        reason = e.Reason;
    }

    Expect(reason == ClusterConfigurationReason.ContextWithoutCapture, "a mapped context without the capture was refused at start");
}

Console.WriteLine(failures == 0 ? "aot consumer: all checks passed" : $"aot consumer: {failures} check(s) failed");
return failures == 0 ? 0 : 1;
