using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Reeve.Cluster.Migrations;

namespace Reeve.Cluster.MigrationScripts;

internal static class EfMigrationCommands
{
    public static (string CreateHistory, IReadOnlyList<ClusterMigrationScript> Migrations) Generate()
    {
        using var context = new ClusterMigrationsDesignTimeFactory().CreateDbContext([]);
        var assembly = context.GetService<IMigrationsAssembly>();
        var generator = context.GetService<IMigrationsSqlGenerator>();
        var initializer = context.GetService<IModelRuntimeInitializer>();
        var history = context.GetService<IHistoryRepository>();
        var provider = context.Database.ProviderName!;

        var migrations = new List<ClusterMigrationScript>();
        foreach (var (id, type) in assembly.Migrations.OrderBy(m => m.Key, StringComparer.Ordinal))
        {
            var migration = assembly.CreateMigration(type, provider);
            var model = migration.TargetModel is { } target ? initializer.Initialize(target, designTime: true, validationLogger: null) : null;
            var commands = generator.Generate(migration.UpOperations, model, MigrationsSqlGenerationOptions.Default);
            if (commands.FirstOrDefault(c => c.TransactionSuppressed) is { } suppressed)
            {
                throw new InvalidOperationException(
                    $"Migration {id} has a statement that runs outside a transaction, and the runner applies each migration in one: {suppressed.CommandText}");
            }

            migrations.Add(new ClusterMigrationScript(
                id,
                [.. commands.Select(c => c.CommandText), history.GetInsertScript(new HistoryRow(id, ProductInfo.GetVersion()))]));
        }

        return (history.GetCreateIfNotExistsScript(), migrations);
    }
}
