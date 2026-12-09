using Microsoft.EntityFrameworkCore;
using Reeve.Cluster.Harness.Containers;

namespace Int.Capture;

public sealed class BulkOperationGuardTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    [Fact]
    public async Task Unmarked_update_of_a_mapped_type_is_refused_without_changing_the_row()
    {
        await using var rig = await CaptureRig.CreateAsync(postgres);
        await using (var connection = await rig.OpenAsync())
        await using (var command = new Npgsql.NpgsqlCommand("INSERT INTO public.setting (id, name, value) VALUES (1, 'one', 'before')", connection))
            await command.ExecuteNonQueryAsync();

        await using var db = rig.NewContext();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => db.Settings.ExecuteUpdateAsync(s => s.SetProperty(e => e.Value, "after")));
        Assert.Contains(nameof(Setting), error.Message);
        Assert.Equal("before", await rig.Log.ScalarAsync<string>("SELECT value FROM public.setting WHERE id = 1"));
    }

    [Fact]
    public async Task Marked_update_of_a_mapped_type_changes_the_row()
    {
        await using var rig = await CaptureRig.CreateAsync(postgres);
        await using (var connection = await rig.OpenAsync())
        await using (var command = new Npgsql.NpgsqlCommand("INSERT INTO public.setting (id, name, value) VALUES (1, 'one', 'before')", connection))
            await command.ExecuteNonQueryAsync();

        await using var db = rig.NewContext();
        Assert.Equal(1, await db.Settings.AppendedToChangeLog().ExecuteUpdateAsync(s => s.SetProperty(e => e.Value, "after")));
        Assert.Equal("after", await rig.Log.ScalarAsync<string>("SELECT value FROM public.setting WHERE id = 1"));
    }

    [Fact]
    public async Task Delete_of_an_unmapped_type_is_allowed()
    {
        await using var rig = await CaptureRig.CreateAsync(postgres);
        await using (var connection = await rig.OpenAsync())
        await using (var command = new Npgsql.NpgsqlCommand("INSERT INTO public.audit (id, text) VALUES (1, 'entry')", connection))
            await command.ExecuteNonQueryAsync();

        await using var db = rig.NewContext();
        Assert.Equal(1, await db.Audits.ExecuteDeleteAsync());
        Assert.Equal(0, await rig.CountAsync("public.audit"));
    }

    [Fact]
    public async Task Unmarked_update_of_an_uncounted_column_of_a_mapped_type_changes_the_row()
    {
        await using var rig = await CaptureRig.CreateAsync(postgres);
        await using (var connection = await rig.OpenAsync())
        await using (var command = new Npgsql.NpgsqlCommand("INSERT INTO public.setting (id, name, value) VALUES (1, 'one', 'before')", connection))
            await command.ExecuteNonQueryAsync();

        await using var db = rig.NewContext();
        Assert.Equal(1, await db.Settings.ExecuteUpdateAsync(s => s.SetProperty(e => e.Note, "noted")));
        Assert.Equal("noted", await rig.Log.ScalarAsync<string>("SELECT note FROM public.setting WHERE id = 1"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_bulk_operation_compiled_without_the_guard_is_refused_when_it_runs_and_changes_nothing(bool update)
    {
        await using var rig = await CaptureRig.CreateAsync(postgres);
        await using (var connection = await rig.OpenAsync())
        await using (var command = new Npgsql.NpgsqlCommand("INSERT INTO public.setting (id, name, value) VALUES (1, 'one', 'before'); INSERT INTO public.audit (id, text) VALUES (1, 'entry')", connection))
            await command.ExecuteNonQueryAsync();

        await using var db = rig.NewContext(interceptors: [UncheckedCompilation.Instance]);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => update
            ? db.Settings.ExecuteUpdateAsync(s => s.SetProperty(e => e.Note, "noted"))
            : db.Audits.ExecuteDeleteAsync());

        Assert.Contains("never checked", error.Message, StringComparison.Ordinal);
        Assert.Equal("before", await rig.Log.ScalarAsync<string>("SELECT coalesce(note, value) FROM public.setting WHERE id = 1"));
        Assert.Equal(1, await rig.CountAsync("public.audit"));
    }

    private sealed class UncheckedCompilation : Microsoft.EntityFrameworkCore.Diagnostics.IQueryExpressionInterceptor
    {
        public static UncheckedCompilation Instance { get; } = new();

        public System.Linq.Expressions.Expression QueryCompilationStarting(System.Linq.Expressions.Expression queryExpression, Microsoft.EntityFrameworkCore.Diagnostics.QueryExpressionEventData eventData) =>
            queryExpression is System.Linq.Expressions.MethodCallExpression { Arguments.Count: > 0 } bulk
            && bulk.Arguments[0] is System.Linq.Expressions.MethodCallExpression { Method.Name: nameof(EntityFrameworkQueryableExtensions.TagWith) } tag
                ? bulk.Update(bulk.Object, [tag.Arguments[0], .. bulk.Arguments.Skip(1)])
                : queryExpression;
    }
}
