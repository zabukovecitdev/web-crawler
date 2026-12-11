using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace SamoBot.Core.Worker;

public sealed class LoopHeartbeatCheck(LoopHeartbeats heartbeats, TimeProvider timeProvider) : IHealthCheck
{
    public static readonly TimeSpan StallAfter = TimeSpan.FromMinutes(10);

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var stalled = heartbeats.SilentSince(timeProvider.GetUtcNow() - StallAfter);
        return Task.FromResult(stalled.Count == 0
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"No batch finished in the last 10 minutes: {string.Join(", ", stalled)}."));
    }
}
