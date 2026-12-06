namespace Analyzers;

public sealed class FloorWriterTests
{
    [Fact]
    public async Task Sql_that_sets_a_floor_outside_the_floor_store_is_an_error()
    {
        var ids = await Compile.IdsAsync(""""
            namespace Reeve.Cluster.Membership;

            internal static class Elsewhere
            {
                internal const string Raw = """
                    UPDATE reeve_cluster.cluster
                    SET floor_moved_by = @by, protocol_floor = @protocol
                    """;

                internal const string Regular = "update reeve_cluster.cluster set Version_Floor = NULL";

                internal const string Verbatim = @"UPDATE reeve_cluster.cluster
                    SET floor_moved_at = now(),
                        version_floor = NULL
                    WHERE id = 1";

                internal static string Interpolated(long floor) => $"UPDATE reeve_cluster.cluster SET protocol_floor = {floor}";
            }
            """");

        Assert.Equal(["RC0001", "RC0001", "RC0001", "RC0001"], ids);
    }

    [Fact]
    public async Task The_floor_store_sets_a_floor_and_other_sql_only_reads_one()
    {
        var ids = await Compile.IdsAsync(""""
            namespace Reeve.Cluster.Floors
            {
                internal sealed class FloorStore
                {
                    internal const string RaiseProtocolSql = """
                        UPDATE reeve_cluster.cluster
                        SET protocol_floor = @protocol, floor_moved_by = @by
                        WHERE protocol_floor < @protocol
                        """;

                    internal static string Lower() => "UPDATE reeve_cluster.cluster SET version_floor = @version";
                }
            }

            namespace Reeve.Cluster.Membership
            {
                internal static class Readers
                {
                    internal const string Where = "UPDATE reeve_cluster.member SET state = 'active' WHERE protocol_floor = 0";
                    internal const string From = "UPDATE reeve_cluster.member SET state = 'active' FROM reeve_cluster.cluster c WHERE c.version_floor = NULL";
                    internal const string Select = "SELECT protocol_floor, version_floor FROM reeve_cluster.cluster";
                    internal const string Comment = "-- SET protocol_floor = 0 is the harness's\nSELECT 1";
                }
            }
            """");

        Assert.Empty(ids);
    }
}
