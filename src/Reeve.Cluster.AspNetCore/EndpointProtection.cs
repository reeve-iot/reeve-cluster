using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Reeve.Cluster.AspNetCore;

/// <summary>Whether an operator endpoint was left without any authorization decision by the application.</summary>
internal static class EndpointProtection
{
    public static bool IsUnprotected(HttpContext context)
    {
        var metadata = context.GetEndpoint()?.Metadata;
        if (metadata is null)
        {
            return true;
        }

        if (metadata.GetMetadata<IAuthorizeData>() is not null || metadata.GetMetadata<AuthorizationPolicy>() is not null ||
            metadata.GetMetadata<IAuthorizationRequirementData>() is not null || metadata.GetMetadata<IAllowAnonymous>() is not null)
        {
            return false;
        }

        return context.RequestServices.GetService<IOptions<AuthorizationOptions>>()?.Value.FallbackPolicy is null;
    }
}
