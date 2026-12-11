using FluentAssertions;
using System.Net;
using System.Net.Http.Json;
using SamoBot.Dashboard.Api.Authentication;
using SamoBot.Dashboard.Api.Contracts;

namespace SamoBot.Dashboard.Tests;

public class AuthOriginCheckTests
{
    [Fact]
    public async Task AForeignOriginIs403OnSignIn()
    {
        await using var host = await AuthTestHost.StartAsync(["ann@a.example"], []);
        host.Validator.Accept("good", new GoogleIdentity("sub-ann", "ann@a.example", true, "Ann", null, null));
        var request = AuthTestHost.Request(HttpMethod.Post, AuthRoutes.GoogleSignIn);
        request.Content = JsonContent.Create(new GoogleSignInRequest("good"));
        request.Headers.Add("Origin", "https://evil.example");

        var response = await host.Client.SendAsync(request);

        response.StatusCode.Should().Be(HttpStatusCode.Forbidden);
        AuthTestHost.CookieFrom(response).Should().BeNull();
    }

    [Fact]
    public async Task OtherApiPathsDoNotCheckTheOrigin()
    {
        await using var host = await AuthTestHost.StartAsync([], []);
        var request = AuthTestHost.Request(HttpMethod.Get, "/api/v1/me");
        request.Headers.Add("Origin", "https://evil.example");

        var response = await host.Client.SendAsync(request);

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }
}
