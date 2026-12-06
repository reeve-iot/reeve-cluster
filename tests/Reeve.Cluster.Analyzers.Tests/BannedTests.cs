namespace Analyzers;

public sealed class BannedTests
{
    private const string Redis = """
        using System.Threading.Tasks;

        namespace StackExchange.Redis
        {
            public class LuaScript
            {
                public static LuaScript Prepare(string script) => new();
            }

            public class LoadedLuaScript
            {
            }

            public interface IDatabase
            {
                object ScriptEvaluate(string script);

                Task<object> ScriptEvaluateAsync(string script);

                Task<object> StringGetAsync(string key);

                Task<object> ExecuteAsync(string command, params object[] args);
            }
        }
        """;

    private const string NpgsqlEntityFramework = """
        namespace Microsoft.EntityFrameworkCore.Metadata.Builders
        {
            public class IndexBuilder
            {
            }
        }

        namespace Microsoft.EntityFrameworkCore
        {
            public static class NpgsqlIndexBuilderExtensions
            {
                public static Metadata.Builders.IndexBuilder IsCreatedConcurrently(this Metadata.Builders.IndexBuilder builder, bool createdConcurrently = true) => builder;

                public static Metadata.Builders.IndexBuilder IsUnique(this Metadata.Builders.IndexBuilder builder) => builder;
            }
        }
        """;

    [Fact]
    public async Task Concurrent_index_builds_session_advisory_locks_and_redis_scripts_in_text_are_errors()
    {
        var ids = await Compile.IdsAsync("""
            namespace Reeve.Cluster.Core;

            internal static class Text
            {
                internal const string Index = "create index concurrently ix on t (c);";
                internal const string Annotation = "Npgsql:CreatedConcurrently";
                internal const string Lock = "select pg_advisory_lock(1);";
                internal const string TryLock = "SELECT pg_try_advisory_lock_shared (1)";
                internal const string Unlock = "SELECT pg_advisory_unlock_all()";
                internal const string Eval = "EVAL";
                internal const string EvalSha = "EVALSHA";
            }
            """);

        Assert.Equal(["RC0005", "RC0005", "RC0005", "RC0005", "RC0005", "RC0005", "RC0005"], ids);
    }

    [Fact]
    public async Task Transaction_advisory_locks_and_plain_commands_are_allowed()
    {
        var ids = await Compile.IdsAsync("""
            namespace Reeve.Cluster.Core;

            internal static class Text
            {
                internal const string XactLock = "select pg_advisory_xact_lock(1);";
                internal const string TryXactLock = "select pg_try_advisory_xact_lock(1);";
                internal const string Index = "CREATE INDEX ix ON t (c);";
                internal const string Get = "GET";
                internal const string Evaluate = "EVALUATE";
                internal const string Comment = "-- not CONCURRENTLY\nSELECT 1";
            }
            """);

        Assert.Empty(ids);
    }

    [Fact]
    public async Task Redis_script_and_concurrent_index_apis_are_errors()
    {
        var diagnostics = await Compile.DiagnosticsAsync(
            """
            using System.Threading.Tasks;
            using Microsoft.EntityFrameworkCore;
            using Microsoft.EntityFrameworkCore.Metadata.Builders;
            using StackExchange.Redis;

            namespace Reeve.Cluster.Core;

            internal static class Calls
            {
                internal static async Task<object> Run(IDatabase db, IndexBuilder index, LoadedLuaScript? loaded)
                {
                    var script = LuaScript.Prepare("return 1");
                    index.IsCreatedConcurrently();
                    db.ScriptEvaluate("return 1");
                    return await db.ScriptEvaluateAsync("return 1");
                }
            }
            """,
            false,
            ("StackExchange.Redis", Redis),
            ("Npgsql.EntityFrameworkCore.PostgreSQL", NpgsqlEntityFramework));

        Assert.Equal(
            ["RC0006@LoadedLuaScript", "RC0006@LuaScript", "RC0006@Prepare", "RC0006@IsCreatedConcurrently", "RC0006@ScriptEvaluate", "RC0006@ScriptEvaluateAsync"],
            diagnostics);
    }

    [Fact]
    public async Task Other_redis_and_index_apis_are_allowed()
    {
        var ids = await Compile.IdsAsync(
            """
            using System.Threading.Tasks;
            using Microsoft.EntityFrameworkCore;
            using Microsoft.EntityFrameworkCore.Metadata.Builders;
            using StackExchange.Redis;

            namespace Reeve.Cluster.Core;

            internal static class Calls
            {
                internal static async Task<object> Run(IDatabase db, IndexBuilder index)
                {
                    index.IsUnique();
                    await db.ExecuteAsync("GET", "key");
                    return await db.StringGetAsync("key");
                }
            }
            """,
            ("StackExchange.Redis", Redis),
            ("Npgsql.EntityFrameworkCore.PostgreSQL", NpgsqlEntityFramework));

        Assert.Empty(ids);
    }
}
