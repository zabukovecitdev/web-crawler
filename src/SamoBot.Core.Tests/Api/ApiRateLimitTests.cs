using FluentAssertions;
using System.Net;

namespace SamoBot.Core.Tests.Api;

public class ApiRateLimitTests
{
    private static HttpRequestMessage Authorized(string url)
    {
        var request = AuthTestHost.Request(HttpMethod.Get, url);
        request.Headers.Add("X-Api-Key", AuthTestHost.ApiKey);
        return request;
    }

    [Fact]
    public async Task TheCallAfterTheBurstIs429WithTheWaitInRetryAfter()
    {
        var settings = new Dictionary<string, string?> { ["RateLimiting:UserPermitsPerMinute"] = "2" };
        await using var host = await AuthTestHost.StartAsync(settings);

        var statuses = new List<HttpStatusCode>();
        for (var i = 0; i < 3; i++)
        {
            statuses.Add((await host.Client.SendAsync(Authorized(AuthTestHost.ProtectedPath))).StatusCode);
        }

        var refused = await host.Client.SendAsync(Authorized(AuthTestHost.ProtectedPath));

        statuses.Should().OnlyContain(s => s == HttpStatusCode.OK);
        refused.StatusCode.Should().Be(HttpStatusCode.TooManyRequests);
        var wait = refused.Headers.RetryAfter!.Delta!.Value.TotalSeconds;
        wait.Should().BeGreaterThan(0).And.BeLessThanOrEqualTo(60);
    }

    [Fact]
    public async Task TheHubPathIsLimitedLikeAnyOther()
    {
        var settings = new Dictionary<string, string?> { ["RateLimiting:UserPermitsPerMinute"] = "1" };
        await using var host = await AuthTestHost.StartAsync(settings);

        var statuses = new List<HttpStatusCode>();
        for (var i = 0; i < 4; i++)
        {
            statuses.Add((await host.Client.SendAsync(Authorized("/hubs/test"))).StatusCode);
        }

        statuses.Take(3).Should().OnlyContain(s => s == HttpStatusCode.NoContent);
        statuses[3].Should().Be(HttpStatusCode.TooManyRequests);
    }
}
