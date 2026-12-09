using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Reeve.Cluster.Migrations;

internal sealed class ClusterMigrationsDesignTimeFactory : IDesignTimeDbContextFactory<ClusterMigrationsDbContext>
{
    private const string NeverDialled = "Host=cluster-design-time.invalid;Database=cluster;Username=none;Password=none";

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Only dotnet-ef, the migration-scripts tool and the tests call this factory, all JIT-compiled.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Only dotnet-ef, the migration-scripts tool and the tests call this factory, all JIT-compiled.")]
    public ClusterMigrationsDbContext CreateDbContext(string[] args) => new(Options(NeverDialled));

    internal static DbContextOptions<ClusterMigrationsDbContext> Options(string connectionString) =>
        new DbContextOptionsBuilder<ClusterMigrationsDbContext>()
            .UseNpgsql(connectionString, npgsql => npgsql.MigrationsHistoryTable(ClusterMigrationsDbContext.HistoryTable, ClusterMigrationsDbContext.Schema))
            .Options;
}
