using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.EntityFrameworkCore;
using Reeve.Cluster;
using Reeve.Cluster.AspNetCore;
using Reeve.Cluster.Sample;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration["Cluster:ConnectionString"]
    ?? throw new InvalidOperationException("Cluster:ConnectionString is required.");

builder.Services.AddReeveCluster(
    new ClusterPorts([typeof(FlagReconciler), typeof(QuotaReconciler), typeof(SettingReconciler)], typeof(AspNetCoreFenceSink)),
    options => builder.Configuration.GetSection(ClusterOptions.SectionName).Bind(options));

builder.Services.AddReeveClusterEntityFrameworkCore(mapping =>
{
    mapping.Entity<Flag>("flag").Key(f => f.Name).AllColumns();
    mapping.Entity<Quota>("quota").Key(q => q.Tenant).Columns(q => q.DailyLimit);
    mapping.Entity<Setting>("setting").Key(s => s.Name).AllColumns();
});
builder.Services.AddDbContext<SampleDb>((services, options) => options.UseNpgsql(connectionString).UseReeveClusterCapture(services));

builder.Services.AddReeveClusterAspNetCore();

var mixedFleet = builder.Configuration.GetValue<bool>("Sample:MixedFleet");
if (mixedFleet)
{
    MixedFleet.AddServices(builder);
}

builder.Services.AddHealthChecks().AddReeveClusterReadiness(tags: ["ready"]);
builder.Services.AddSignalR();

builder.Services.AddSingleton<TokenService>();
builder.Services.AddAuthentication(TokenAuthenticationHandler.SchemeName).AddScheme<AuthenticationSchemeOptions, TokenAuthenticationHandler>(TokenAuthenticationHandler.SchemeName, null);
builder.Services.AddAuthorization();

var app = builder.Build();

if (args is ["--lower-floor", var floorVersion])
{
    var lowering = await app.Services.GetRequiredService<IClusterFloorCommand>().LowerVersionFloorAsync(floorVersion, "mixed-version-harness");
    Console.WriteLine($"harness: floor-lowering {lowering}");
    Environment.ExitCode = lowering == FloorLowering.Lowered ? 0 : 1;
    return;
}

await app.Services.GetRequiredService<IClusterMigrationRunner>().MigrateAsync();
await SampleSchema.EnsureAsync(connectionString, CancellationToken.None);

app.UseReeveCluster();
app.UseAuthentication();
app.UseAuthorization();

Endpoints.Map(app, mixedFleet);

await app.RunAsync();
