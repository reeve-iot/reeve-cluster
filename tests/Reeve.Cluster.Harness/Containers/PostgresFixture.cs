using DotNet.Testcontainers.Containers;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Reeve.Cluster.Harness.Containers;

public sealed class PostgresFixture : IAsyncLifetime
{
    public const string Image = "postgres:18";

    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder(Image).Build();

    public string ConnectionString => _container.GetConnectionString();

    public ValueTask InitializeAsync() => new ValueTask(_container.StartAsync());

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    public Task<ExecResult> ExecAsync(IList<string> command, CancellationToken cancellationToken = default) =>
        _container.ExecAsync(command, cancellationToken);

    public async Task<NpgsqlConnection> OpenConnectionAsync(CancellationToken cancellationToken = default)
    {
        var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync(cancellationToken);
        return connection;
    }
}
