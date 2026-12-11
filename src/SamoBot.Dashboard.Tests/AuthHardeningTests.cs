using FluentAssertions;
using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.Hosting;
using SamoBot.Dashboard.Api.Authentication;
using SamoBot.Dashboard.Api.Contracts;
using SamoBot.Dashboard.Api.Hosting;

namespace SamoBot.Dashboard.Tests;

public class AuthHardeningTests
{
    private static readonly GoogleIdentity Ann = new("sub-ann", "ann@a.example", true, "Ann A", null, null);

    private static async Task<string> SetCookieAsync(string environment, string? allowInsecure)
    {
        var settings = new Dictionary<string, string?>();
        if (allowInsecure is not null)
        {
            settings["Auth:AllowInsecureCookie"] = allowInsecure;
        }

        await using var host = await AuthTestHost.StartAsync(["ann@a.example"], [], null, environment, settings);
        host.Validator.Accept("good", Ann);
        var response = await host.Client.PostAsJsonAsync(AuthRoutes.GoogleSignIn, new GoogleSignInRequest("good"));
        return response.Headers.GetValues("Set-Cookie").Single().ToLowerInvariant();
    }

    [Fact]
    public async Task ProductionCookieIsSecureByDefault()
    {
        (await SetCookieAsync(Environments.Production, null)).Should().Contain("secure");
    }

    [Fact]
    public async Task ProductionCookieIsNotSecureWhenInsecureIsAllowed()
    {
        (await SetCookieAsync(Environments.Production, "true")).Should().NotContain("secure");
    }

    [Fact]
    public async Task DevelopmentCookieIsNotSecure()
    {
        (await SetCookieAsync(Environments.Development, null)).Should().NotContain("secure");
    }

    [Fact]
    public async Task TheCallAfterTheBurstIs429WithTheWaitInRetryAfter()
    {
        var settings = new Dictionary<string, string?> { ["RateLimiting:AnonymousPermitsPerMinute"] = "2" };
        await using var host = await AuthTestHost.StartAsync([], [], extraSettings: settings);

        var statuses = new List<HttpStatusCode>();
        for (var i = 0; i < 3; i++)
        {
            statuses.Add((await host.Client.GetAsync("/api/v1/me")).StatusCode);
        }

        var refused = await host.Client.GetAsync("/api/v1/me");

        statuses.Should().OnlyContain(s => s == HttpStatusCode.Unauthorized);
        refused.StatusCode.Should().Be(HttpStatusCode.TooManyRequests);
        var wait = refused.Headers.RetryAfter!.Delta!.Value.TotalSeconds;
        wait.Should().BeGreaterThan(0).And.BeLessThanOrEqualTo(60);
    }

    [Fact]
    public async Task SignInHasItsOwnStricterLimit()
    {
        var settings = new Dictionary<string, string?> { ["RateLimiting:SignInPermitsPerMinute"] = "1" };
        await using var host = await AuthTestHost.StartAsync([], [], extraSettings: settings);

        var statuses = new List<HttpStatusCode>();
        for (var i = 0; i < 4; i++)
        {
            statuses.Add((await host.Client.PostAsJsonAsync(AuthRoutes.GoogleSignIn, new GoogleSignInRequest("unknown"))).StatusCode);
        }

        statuses.Take(3).Should().OnlyContain(s => s == HttpStatusCode.Unauthorized);
        statuses[3].Should().Be(HttpStatusCode.TooManyRequests);
    }
}
