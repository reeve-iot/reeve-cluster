using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Reeve.Cluster.Core;

#pragma warning disable CA2007

namespace Reeve.Cluster.Migrations;

internal sealed partial class ClusterMigrationRunner : IClusterMigrationRunner
{
    public const long AdvisoryLockKey = 0x524545564D494752;

    private const int CancellationTimeoutMilliseconds = 10_000;
    private const int TcpKeepAliveIdleSeconds = 10;
    private const int TcpKeepAliveIntervalSeconds = 5;
    private const int TcpKeepAliveCount = 3;
    private const int TcpUserTimeoutMilliseconds = 30_000;
    private const int ClientConnectionCheckMilliseconds = 10_000;
    private const string History = "reeve_cluster.\"__ClusterMigrationsHistory\"";
    private const string HistoryExistsSql = "SELECT pg_catalog.to_regclass('" + History + "') IS NOT NULL";
    private const string HistorySql = "SELECT \"MigrationId\" FROM " + History + " ORDER BY \"MigrationId\"";
    private const string LockHistorySql = "LOCK TABLE " + History + " IN ACCESS EXCLUSIVE MODE";
    private static readonly string ServerKeepAliveSql = string.Create(CultureInfo.InvariantCulture, $"SET tcp_keepalives_idle = {TcpKeepAliveIdleSeconds}; SET tcp_keepalives_interval = {TcpKeepAliveIntervalSeconds}; SET tcp_keepalives_count = {TcpKeepAliveCount}; SET tcp_user_timeout = {TcpUserTimeoutMilliseconds}; SET client_connection_check_interval = {ClientConnectionCheckMilliseconds}");

    private readonly IOptions<ClusterMigrationOptions> options;
    private readonly ILogger<ClusterMigrationRunner> logger;

    public ClusterMigrationRunner(IOptions<ClusterMigrationOptions> options, ILogger<ClusterMigrationRunner> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        this.options = options;
        this.logger = logger;
    }

    public async Task<ClusterMigrationResult> MigrateAsync(CancellationToken cancellationToken = default)
    {
        var connectionString = options.Value.ConnectionString
            ?? throw new InvalidOperationException("ClusterMigrationOptions.ConnectionString is required.");

        var statementTimeout = new NpgsqlConnectionStringBuilder(connectionString).CommandTimeout;

        await using var source = new ClusterDataSource(new ClusterOptions { ConnectionString = connectionString }, builder =>
        {
            builder.CommandTimeout = 0;
            builder.CancellationTimeout = CancellationTimeoutMilliseconds;
            builder.TcpKeepAlive = true;
            builder.TcpKeepAliveTime = TcpKeepAliveIdleSeconds;
            builder.TcpKeepAliveInterval = TcpKeepAliveIntervalSeconds;
        });

        await using var connection = await source.DataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (var keepAlive = Statement(ServerKeepAliveSql, connection, statementTimeout))
        {
            await keepAlive.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var versionCommand = Statement("SELECT current_setting('server_version_num')::int", connection, statementTimeout))
        {
            var serverVersionNum = (int)(await versionCommand.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
            if (PostgreSqlVersion.Refusal(serverVersionNum) is { } refusal)
            {
                throw refusal;
            }
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        await using (var lockCommand = Statement("SELECT pg_advisory_xact_lock(@key)", connection, statementTimeout, transaction))
        {
            lockCommand.Parameters.AddWithValue("key", AdvisoryLockKey);
            await lockCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var migrations = await source.DataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (var keepAlive = Statement(ServerKeepAliveSql, migrations, statementTimeout))
        {
            await keepAlive.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var applied = await AppliedAsync(migrations, statementTimeout, cancellationToken).ConfigureAwait(false);
        var pending = ClusterMigrationScripts.Migrations.Where(m => !applied.Contains(m.Id, StringComparer.OrdinalIgnoreCase)).ToList();
        if (pending.Count > 0)
        {
            await RunInTransactionAsync(migrations, statementTimeout, [ClusterMigrationScripts.CreateHistory], cancellationToken).ConfigureAwait(false);
            foreach (var migration in pending)
            {
                await RunInTransactionAsync(migrations, statementTimeout, [LockHistorySql, .. migration.Statements], cancellationToken).ConfigureAwait(false);
            }
        }

        cancellationToken.ThrowIfCancellationRequested();

        var last = (await AppliedAsync(migrations, statementTimeout, cancellationToken).ConfigureAwait(false)).LastOrDefault();
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        var ids = pending.Select(m => m.Id).ToList();
        LogRun(logger, ids.Count, last ?? "none");
        return new ClusterMigrationResult(ids, last);
    }

    private static async Task<List<string>> AppliedAsync(NpgsqlConnection connection, int statementTimeout, CancellationToken cancellationToken)
    {
        await using (var exists = Statement(HistoryExistsSql, connection, statementTimeout))
        {
            if (!(bool)(await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!)
            {
                return [];
            }
        }

        await using var read = Statement(HistorySql, connection, statementTimeout);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var ids = new List<string>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            ids.Add(reader.GetString(0));
        }

        return ids;
    }

    private static async Task RunInTransactionAsync(NpgsqlConnection connection, int statementTimeout, IReadOnlyList<string> statements, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        foreach (var sql in statements)
        {
            await using var command = Statement(sql, connection, statementTimeout, transaction);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static NpgsqlCommand Statement(string sql, NpgsqlConnection connection, int statementTimeout, NpgsqlTransaction? transaction = null) =>
        new(sql, connection, transaction) { CommandTimeout = statementTimeout };

    [LoggerMessage(Level = LogLevel.Information, Message = "reeve_cluster migrations: applied {Applied}, last migration {LastMigration}")]
    private static partial void LogRun(ILogger logger, int applied, string lastMigration);
}
