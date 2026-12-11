using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace SamoBot.Hosting;

public static class HealthExtensions
{
    public const string Live = "/health/live";

    public const string Ready = "/health/ready";

    public const string Startup = "/health/startup";

    public const string LiveTag = "live";

    public static readonly TimeSpan PostgresTimeout = TimeSpan.FromSeconds(3);

    private const string ReadyTag = "ready";

    private const string StartupTag = "startup";

    public static IHealthChecksBuilder AddSamoBotHealth(this IServiceCollection services) =>
        services.AddSamoBotHostHealth()
            .AddCheck<PostgresHealthCheck>("postgres", HealthStatus.Unhealthy, [ReadyTag], PostgresTimeout);

    public static IHealthChecksBuilder AddSamoBotHostHealth(this IServiceCollection services) =>
        services.AddHealthChecks().AddCheck<HostStartedCheck>("started", tags: [StartupTag, ReadyTag]);

    public static void MapSamoBotHealth(this IEndpointRouteBuilder endpoints)
    {
        Map(endpoints, Live, LiveTag);
        Map(endpoints, Ready, ReadyTag);
        Map(endpoints, Startup, StartupTag);
    }

    private static void Map(IEndpointRouteBuilder endpoints, string route, string tag) =>
        endpoints.MapHealthChecks(route, new HealthCheckOptions { Predicate = registration => registration.Tags.Contains(tag) })
            .AllowAnonymous()
            .DisableRateLimiting();
}
