using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Reeve.Cluster.Harness.Containers;
using Reeve.Cluster.Harness.Schema;
using Reeve.Cluster.Migrations;

namespace Int.Migrations;

public sealed class EfBaselineSchemaTests : IClassFixture<PostgresFixture>
{
    private readonly PostgresFixture postgres;

    public EfBaselineSchemaTests(PostgresFixture postgres)
    {
        this.postgres = postgres;
    }

    [Fact]
    public async Task I25_every_sequence_of_the_EF_built_schema_is_CACHE_1()
    {
        var cs = await postgres.CreateDatabaseAsync();
        await MigrateWithEfAsync(cs);

        await using var connection = await OpenAsync(cs);
        await SchemaAssertions.EverySequenceIsCacheOneAsync(connection);
    }

    [Fact]
    public async Task The_baseline_is_recorded_in_the_clusters_own_history_table_and_not_in_EFs_default()
    {
        var cs = await postgres.CreateDatabaseAsync();
        await MigrateWithEfAsync(cs);

        await using var connection = await OpenAsync(cs);
        var ids = await RowsAsync(connection, "SELECT \"MigrationId\" FROM reeve_cluster.\"__ClusterMigrationsHistory\" ORDER BY \"MigrationId\"");
        var inTheAssembly = typeof(ClusterMigrationsDbContext).Assembly.GetTypes()
            .Select(t => t.GetCustomAttribute<Microsoft.EntityFrameworkCore.Migrations.MigrationAttribute>()?.Id)
            .OfType<string>()
            .Order(StringComparer.Ordinal)
            .ToList();

        Assert.Equal(inTheAssembly, ids);
        Assert.EndsWith("_ClusterInitialBaseline", ids[0], StringComparison.Ordinal);
        Assert.Equal("1", (await RowsAsync(connection, "SELECT count(*) FROM pg_class WHERE relname = '__ClusterMigrationsHistory'")).Single());
        Assert.Empty(await RowsAsync(connection, "SELECT 1 FROM pg_class WHERE relname = '__EFMigrationsHistory'"));
    }

    [Fact]
    public async Task The_runner_builds_the_schema_and_history_that_EF_Core_builds()
    {
        var byEf = await postgres.CreateDatabaseAsync();
        var byRunner = await postgres.CreateDatabaseAsync();
        await MigrateWithEfAsync(byEf);
        await ClusterRunners.For(byRunner).MigrateAsync();

        await using var ef = await OpenAsync(byEf);
        await using var runner = await OpenAsync(byRunner);
        foreach (var query in CatalogQueries)
        {
            var expected = await RowsAsync(ef, query);
            Assert.NotEmpty(expected);
            Assert.Equal(expected, await RowsAsync(runner, query));
        }
    }

    [Fact]
    public async Task A_database_EF_Core_migrated_has_nothing_pending_for_the_runner_and_the_reverse()
    {
        var byEf = await postgres.CreateDatabaseAsync();
        var byRunner = await postgres.CreateDatabaseAsync();
        await MigrateWithEfAsync(byEf);
        await ClusterRunners.For(byRunner).MigrateAsync();

        var rerun = await ClusterRunners.For(byEf).MigrateAsync();
        await using var context = new ClusterMigrationsDbContext(ClusterMigrationsDesignTimeFactory.Options(byRunner));

        Assert.Empty(rerun.AppliedMigrations);
        Assert.Empty(await context.Database.GetPendingMigrationsAsync());
    }

    private static readonly string[] CatalogQueries =
    [
        """
        SELECT c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' ' || a.attnotnull || ' ' || coalesce(pg_get_expr(d.adbin, d.adrelid), '') || ' ' || a.attidentity::text
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE n.nspname = 'reeve_cluster' AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'v')
        """,
        "SELECT conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace = 'reeve_cluster'::regnamespace",
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'reeve_cluster'",
        "SELECT sequencename || ' ' || start_value || ' ' || increment_by || ' ' || cache_size || ' ' || cycle FROM pg_sequences WHERE schemaname = 'reeve_cluster'",
        "SELECT pg_get_functiondef(p.oid) FROM pg_proc p WHERE p.pronamespace = 'reeve_cluster'::regnamespace",
        "SELECT pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid WHERE c.relnamespace = 'reeve_cluster'::regnamespace AND NOT t.tgisinternal",
        "SELECT \"MigrationId\" || ' ' || \"ProductVersion\" FROM reeve_cluster.\"__ClusterMigrationsHistory\"",
        "SELECT id || ' ' || protocol_floor || ' ' || coalesce(version_floor, '') || ' ' || horizon_seq FROM reeve_cluster.cluster",
        "SELECT id || ' ' || acked_seq FROM reeve_cluster.change_ack",
    ];

    private static async Task MigrateWithEfAsync(string connectionString)
    {
        await using var context = new ClusterMigrationsDbContext(ClusterMigrationsDesignTimeFactory.Options(connectionString));
        await context.Database.MigrateAsync();
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string query)
    {
        await using var command = new NpgsqlCommand(query, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var rows = new List<string>();
        while (await reader.ReadAsync())
        {
            rows.Add(reader.IsDBNull(0) ? "<null>" : Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)!);
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }
}
