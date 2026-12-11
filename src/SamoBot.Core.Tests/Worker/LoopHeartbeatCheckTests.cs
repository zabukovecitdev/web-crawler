using FluentAssertions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Tests.Fakes;
using SamoBot.Core.Worker;

namespace SamoBot.Core.Tests.Worker;

public class LoopHeartbeatCheckTests
{
    private readonly FakeTimeProvider _time = new(TestData.Now);
    private readonly LoopHeartbeats _heartbeats;
    private readonly LoopHeartbeatCheck _check;

    public LoopHeartbeatCheckTests()
    {
        _heartbeats = new LoopHeartbeats(_time);
        _check = new LoopHeartbeatCheck(_heartbeats, _time);
    }

    private async Task<HealthCheckResult> Check() => await _check.CheckHealthAsync(new HealthCheckContext());

    [Fact]
    public async Task ALoopThatBeatWithinTheStallLimitIsHealthy()
    {
        _heartbeats.Beat("CrawlBatchHandler");
        _time.Advance(LoopHeartbeatCheck.StallAfter);

        (await Check()).Status.Should().Be(HealthStatus.Healthy);
    }

    [Fact]
    public async Task ALoopSilentForLongerThanTheStallLimitIsUnhealthyAndNamed()
    {
        _heartbeats.Beat("CrawlBatchHandler");
        _heartbeats.Beat("ParseBatchHandler");
        _time.Advance(LoopHeartbeatCheck.StallAfter + TimeSpan.FromSeconds(1));
        _heartbeats.Beat("ParseBatchHandler");

        var result = await Check();

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Contain("CrawlBatchHandler").And.NotContain("ParseBatchHandler");
    }

    [Fact]
    public async Task AStoppedLoopIsNotCounted()
    {
        _heartbeats.Beat("CrawlBatchHandler");
        _heartbeats.Stopped("CrawlBatchHandler");
        _time.Advance(LoopHeartbeatCheck.StallAfter * 2);

        (await Check()).Status.Should().Be(HealthStatus.Healthy);
    }
}
