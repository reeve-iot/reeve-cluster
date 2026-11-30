using Xunit;

namespace Reeve.Cluster.Harness.Stack;

public sealed class StackFixture : IAsyncLifetime
{
    private readonly ClusterStack stack = new();

    internal ClusterStack Stack => stack;

    public ValueTask InitializeAsync() => stack.InitializeAsync();

    public ValueTask DisposeAsync() => stack.DisposeAsync();
}
