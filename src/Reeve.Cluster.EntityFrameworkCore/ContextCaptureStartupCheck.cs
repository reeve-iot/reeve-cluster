using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Reeve.Cluster.EntityFrameworkCore;

internal sealed record DbContextServiceCollection(IServiceCollection Services);

internal sealed class ContextCaptureStartupCheck(
    DbContextServiceCollection registrations,
    IServiceScopeFactory scopes,
    IClusterMapping mapping) : IHostedLifecycleService
{
    public Task StartingAsync(CancellationToken cancellationToken) => CheckAsync(cancellationToken);

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task CheckAsync(CancellationToken cancellationToken)
    {
        var optionsTypes = registrations.Services
            .Where(descriptor => !descriptor.IsKeyedService
                && descriptor.ServiceType.IsConstructedGenericType
                && descriptor.ServiceType.GetGenericTypeDefinition() == typeof(DbContextOptions<>))
            .Select(descriptor => descriptor.ServiceType)
            .Distinct()
            .ToArray();

        var scope = scopes.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            foreach (var optionsType in optionsTypes)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await CheckContextAsync(scope.ServiceProvider, optionsType, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task CheckContextAsync(IServiceProvider services, Type optionsType, CancellationToken cancellationToken)
    {
        var contextType = optionsType.GenericTypeArguments[0];
        object options;
        try
        {
            options = services.GetRequiredService(optionsType);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw Refusal(
                $"The DbContextOptions<{contextType.Name}> for {contextType.FullName} must resolve outside an HTTP request at host start.",
                exception);
        }

        if (HasCapture((IDbContextOptions)options))
        {
            return;
        }

        if (!registrations.Services.Any(descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == contextType))
        {
            throw Refusal(
                $"Context {contextType.FullName} has DbContextOptions<{contextType.Name}> registered but is not itself a service, so the start "
                + "check cannot build it. Register it with AddDbContext, AddDbContextPool, AddDbContextFactory or AddPooledDbContextFactory, "
                + "or add UseReeveClusterCapture(services) to the options registered for it.");
        }

        DbContext context;
        try
        {
            context = (DbContext)services.GetRequiredService(contextType);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw Refusal($"The start check could not construct context {contextType.FullName}.", exception);
        }

        Type? mappedType;
        await using (context.ConfigureAwait(false))
        {
            if (HasCapture(context.GetService<IDbContextOptions>()))
            {
                return;
            }

            try
            {
                mappedType = context.Model.GetEntityTypes()
                    .FirstOrDefault(entity => mapping.Find(entity.ClrType) is not null)?.ClrType;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                throw Refusal($"The start check could not build the model for context {contextType.FullName}.", exception);
            }
        }

        if (mappedType is not null)
        {
            throw Refusal(
                $"Context {contextType.FullName} has mapped entity {mappedType.FullName} but no ClusterCaptureInterceptor. "
                + "Add UseReeveClusterCapture(services) to its options.");
        }
    }

    private static bool HasCapture(IDbContextOptions options) => options.Extensions
        .OfType<CoreOptionsExtension>()
        .Any(extension => extension.Interceptors?.Any(interceptor => interceptor is ClusterCaptureInterceptor) == true);

    private static ClusterConfigurationException Refusal(string message, Exception? inner = null) =>
        inner is null
            ? new ClusterConfigurationException(ClusterConfigurationReason.ContextWithoutCapture, message)
            : new ClusterConfigurationException(ClusterConfigurationReason.ContextWithoutCapture, message, inner);
}
