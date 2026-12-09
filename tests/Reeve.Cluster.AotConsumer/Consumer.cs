using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Reeve.Cluster.AotConsumer.Unguarded;

namespace Reeve.Cluster.AotConsumer;

public class Setting
{
    public string Name { get; set; } = "";

    public string Value { get; set; } = "";

    public string? Note { get; set; }
}

public sealed class AotDb(DbContextOptions<AotDb> options) : DbContext(options)
{
    public DbSet<Setting> Settings => Set<Setting>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) => Consumer.MapSetting(modelBuilder);
}

public sealed class SettingReconciler : IReconciler
{
    public string AggregateType => "setting";

    public Task<ReconcileResult> ReconcileAsync(ReconcileContext context, CancellationToken cancellationToken) =>
        Task.FromResult(new ReconcileResult(context.Previous ?? "settings"));
}

public sealed class FlagReconciler : IReconciler
{
    public string AggregateType => "flag";

    public Task<ReconcileResult> ReconcileAsync(ReconcileContext context, CancellationToken cancellationToken) =>
        Task.FromResult(new ReconcileResult(context.Previous ?? "flags"));
}

public static class Consumer
{
    public const string DesignTimeConnectionString = "Host=aot-consumer-design-time.invalid;Database=none;Username=none;Password=none";

    public static IHost Build(string connectionString, bool capture)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddReeveCluster(Ports(), options =>
        {
            options.ConnectionString = connectionString;
            options.ReplicaId = "aot-consumer";
            options.ReconcileTimeout = TimeSpan.FromSeconds(10);
        });
        builder.Services.AddReeveClusterEntityFrameworkCore(mapping =>
        {
            mapping.Entity<Setting>("setting").Key(s => s.Name).Columns(s => s.Value);
            mapping.Entity<Flag>("flag").Key(f => f.Name).AllColumns();
        });
        builder.Services.AddDbContext<AotDb>((services, options) =>
        {
            options.UseNpgsql(connectionString);
            if (capture)
            {
                options.UseReeveClusterCapture(services);
            }
        });
        builder.Services.AddDbContext<UnguardedDb>((services, options) =>
        {
            options.UseNpgsql(connectionString);
            options.UseReeveClusterCapture(services);
        });
        return builder.Build();
    }

    public static void MapSetting(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<Setting>(e =>
        {
            e.ToTable("setting");
            e.HasKey(x => x.Name);
            e.Property(x => x.Name).HasColumnName("name");
            e.Property(x => x.Value).HasColumnName("value");
            e.Property(x => x.Note).HasColumnName("note");
        });

    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicConstructors, typeof(SettingReconciler))]
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicConstructors, typeof(FlagReconciler))]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The reconcilers' constructors are kept by DynamicDependency.")]
    private static ClusterPorts Ports() => new([typeof(SettingReconciler), typeof(FlagReconciler)], typeof(NoFenceSink));

    public static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    public static async Task<long> CountAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    public static async Task UntilServingAsync(IServiceProvider services)
    {
        var phase = services.GetRequiredService<IReplicaPhase>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var current = phase.Current;
        while (current != ReplicaPhase.Serving)
        {
            current = await phase.WaitForChangeAsync(current, deadline.Token);
        }
    }
}
