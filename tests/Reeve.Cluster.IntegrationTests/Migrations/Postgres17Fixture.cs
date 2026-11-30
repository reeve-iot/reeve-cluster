using Testcontainers.PostgreSql;

namespace Int.Migrations;

public sealed class Postgres17Fixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer container = new PostgreSqlBuilder("postgres:17").Build();

    public string ConnectionString => container.GetConnectionString();

    public ValueTask InitializeAsync() => new ValueTask(container.StartAsync());

    public ValueTask DisposeAsync() => container.DisposeAsync();
}
