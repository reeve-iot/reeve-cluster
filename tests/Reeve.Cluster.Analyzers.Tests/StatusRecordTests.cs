namespace Analyzers;

public sealed class StatusRecordTests
{
    [Fact]
    public async Task A_select_from_fence_history_outside_the_record_and_the_status_read_is_an_error()
    {
        var ids = await Compile.IdsAsync(""""
            namespace Reeve.Cluster.Membership
            {
                internal sealed class FenceStore
                {
                    internal const string RecordSql = "DELETE FROM reeve_cluster.fence_history WHERE replica_id = @id";
                    internal const string OtherSql = "SELECT trigger FROM reeve_cluster.fence_history WHERE replica_id = @id";
                }
            }

            namespace Reeve.Cluster.Status
            {
                internal sealed class StatusStore
                {
                    internal const string FencesSql = """
                        SELECT replica_id FROM reeve_cluster.fence_history
                        """;

                    internal static string Joined() => "SELECT 1 FROM reeve_cluster.member m JOIN reeve_cluster.fence_history f ON f.replica_id = m.replica_id";
                }
            }

            namespace Reeve.Cluster.Core
            {
                internal static class Elsewhere
                {
                    internal const string Bare = "select 1 from\n  Reeve_Cluster.fence_history";
                    internal const string Unqualified = "SELECT 1 FROM fence_history";
                    internal const string Insert = "INSERT INTO reeve_cluster.fence_history (replica_id) VALUES (@id)";
                    internal const string Comment = "-- FROM reeve_cluster.fence_history is the status read's\nSELECT 1";
                }
            }
            """");

        Assert.Equal(["RC0003", "RC0003", "RC0003", "RC0003"], ids);
    }

    [Fact]
    public async Task A_select_from_member_status_outside_the_status_store_is_an_error()
    {
        var ids = await Compile.IdsAsync("""
            namespace Reeve.Cluster.Status
            {
                internal sealed class StatusStore
                {
                    internal const string SweepSql = "DELETE FROM reeve_cluster.member_status s";

                    internal static string Read() => "SELECT payload FROM reeve_cluster.member_status WHERE replica_id = @id";
                }
            }

            namespace Reeve.Cluster.Core
            {
                internal static class Elsewhere
                {
                    internal const string Read = "SELECT payload FROM reeve_cluster.member_status WHERE replica_id = @id";
                    internal const string Sweep = "DELETE FROM reeve_cluster.member_status s";
                    internal const string Insert = "INSERT INTO reeve_cluster.member_status (replica_id) VALUES (@id)";
                }
            }
            """);

        Assert.Equal(["RC0004", "RC0004"], ids);
    }
}
