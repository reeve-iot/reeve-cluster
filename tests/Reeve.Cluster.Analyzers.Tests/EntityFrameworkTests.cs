namespace Analyzers;

public sealed class EntityFrameworkTests
{
    private static readonly (string, string)[] Libraries =
    [
        ("Microsoft.EntityFrameworkCore", """
            namespace Microsoft.EntityFrameworkCore
            {
                public class DbContext
                {
                    public object Database => new();
                }
            }
            """),
        ("Npgsql.EntityFrameworkCore.PostgreSQL", """
            namespace Microsoft.Extensions.DependencyInjection
            {
                public static class NpgsqlServiceCollectionExtensions
                {
                    public static object AddEntityFrameworkNpgsql(this object services) => services;
                }
            }
            """),
    ];

    private const string Uses = """
        using Microsoft.EntityFrameworkCore;
        using Microsoft.Extensions.DependencyInjection;

        namespace {0}
        {{
            internal sealed class ClusterContext : DbContext
            {{
            }}

            internal static class User
            {{
                internal static object Run(ClusterContext context, object services)
                {{
                    services.AddEntityFrameworkNpgsql();
                    return context.Database;
                }}
            }}
        }}
        """;

    [Fact]
    public async Task Entity_Framework_outside_the_migrations_namespace_is_an_error_where_the_project_opts_in()
    {
        var diagnostics = await Compile.DiagnosticsAsync(string.Format(Uses, "Reeve.Cluster.Core"), true, Libraries);

        Assert.Equal(["RC0007@DbContext", "RC0007@AddEntityFrameworkNpgsql", "RC0007@Database"], diagnostics);
    }

    [Theory]
    [InlineData("Reeve.Cluster.Migrations")]
    [InlineData("Reeve.Cluster.Migrations.Model")]
    public async Task Entity_Framework_in_the_migrations_namespace_is_allowed(string ns)
    {
        Assert.Empty(await Compile.DiagnosticsAsync(string.Format(Uses, ns), true, Libraries));
    }

    [Fact]
    public async Task A_project_that_does_not_opt_in_uses_Entity_Framework_anywhere()
    {
        Assert.Empty(await Compile.DiagnosticsAsync(string.Format(Uses, "Reeve.Cluster.Core"), false, Libraries));
    }
}
