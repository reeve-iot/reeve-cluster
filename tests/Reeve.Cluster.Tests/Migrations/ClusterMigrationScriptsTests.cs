using Reeve.Cluster.Migrations;
using Reeve.Cluster.MigrationScripts;

namespace Unit.Migrations;

public sealed class ClusterMigrationScriptsTests
{
    private const string Regenerate = "The runner's scripts are not what EF Core's migrator runs for the shipped migrations. Regenerate them from the repository root: dotnet run --project tools/MigrationScripts";

    [Fact]
    public void The_runner_creates_the_history_table_with_the_statement_EF_Core_runs()
    {
        var (createHistory, _) = EfMigrationCommands.Generate();

        Assert.True(Normalized(createHistory) == Normalized(ClusterMigrationScripts.CreateHistory), Regenerate);
    }

    [Fact]
    public void The_runner_applies_every_shipped_migration_with_the_statements_EF_Cores_migrator_runs()
    {
        var (_, expected) = EfMigrationCommands.Generate();

        Assert.True(expected.Select(m => m.Id).SequenceEqual(ClusterMigrationScripts.Migrations.Select(m => m.Id)), Regenerate);
        foreach (var (generated, shipped) in expected.Zip(ClusterMigrationScripts.Migrations))
        {
            Assert.True(generated.Statements.Select(Normalized).SequenceEqual(shipped.Statements.Select(Normalized)), $"{shipped.Id}: {Regenerate}");
        }
    }

    private static string Normalized(string sql) => sql.Replace("\r\n", "\n", StringComparison.Ordinal);
}
