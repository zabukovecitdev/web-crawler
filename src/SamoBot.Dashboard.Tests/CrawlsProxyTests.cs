using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using SamoBot.Dashboard.Api.Authentication;

namespace SamoBot.Dashboard.Tests;

public class CrawlsProxyTests
{
    private const string Id = "0193b2a4-6d2e-7c1b-9a3f-1f2e3d4c5b6a";

    private static readonly GoogleIdentity Ann = new("sub-ann", "ann@a.example", true, "Ann A", null, null);

    private static async Task<(AuthTestHost Host, string Cookie)> SignedInAsync()
    {
        var host = await AuthTestHost.StartAsync(["ann@a.example"], []);
        host.Validator.Accept("good", Ann);
        return (host, await host.SignInAsync("good"));
    }

    [Fact]
    public async Task ListingNeedsASignedInUser()
    {
        await using var host = await AuthTestHost.StartAsync(["ann@a.example"], []);

        var response = await host.Client.GetAsync("/api/v1/crawls");

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
        host.Core.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task ListingCallsTheCoreWithTheServerKeyAndRelaysTheBody()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Body = """{"items":[],"nextCursor":"abc"}""";

        var response = await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Get, "/api/v1/crawls?cursor=x%2Fy&limit=5", cookie));

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        (await response.Content.ReadAsStringAsync()).Should().Contain("\"nextCursor\":\"abc\"");
        var sent = host.Core.Requests.Single();
        sent.RequestUri!.ToString().Should().Be("http://core.test/v1/crawls?cursor=x%2Fy&limit=5");
        sent.Headers.Authorization!.ToString().Should().Be($"Bearer {AuthTestHost.CoreKey}");
    }

    [Fact]
    public async Task StartingForwardsTheBodyAndKeepsTheAcceptedStatus()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Status = HttpStatusCode.Accepted;
        host.Core.Body = $$"""{"id":"{{Id}}","status":"running"}""";
        var request = AuthTestHost.Request(HttpMethod.Post, "/api/v1/crawls", cookie, csrf: true);
        request.Content = JsonContent.Create(new { conversationId = Id, url = "https://example.com/" });

        var response = await host.Client.SendAsync(request);

        response.StatusCode.Should().Be(HttpStatusCode.Accepted);
        host.Core.Requests.Single().Method.Should().Be(HttpMethod.Post);
        host.Core.Bodies.Single().Should().Contain("\"url\":\"https://example.com/\"").And.Contain($"\"conversationId\":\"{Id}\"");
    }

    [Fact]
    public async Task StartingWithoutTheCsrfHeaderNeverReachesTheCore()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        var request = AuthTestHost.Request(HttpMethod.Post, "/api/v1/crawls", cookie);
        request.Content = JsonContent.Create(new { url = "https://example.com/" });

        var response = await host.Client.SendAsync(request);

        response.StatusCode.Should().Be(HttpStatusCode.Forbidden);
        host.Core.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task ACoreProblemIsRelayedWithItsStatus()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Status = HttpStatusCode.UnprocessableEntity;
        host.Core.ContentType = "application/problem+json";
        host.Core.Body = """{"title":"Idempotency key reused with different options","status":422}""";
        var request = AuthTestHost.Request(HttpMethod.Post, "/api/v1/crawls", cookie, csrf: true);
        request.Content = JsonContent.Create(new { url = "https://example.com/" });

        var response = await host.Client.SendAsync(request);

        response.StatusCode.Should().Be(HttpStatusCode.UnprocessableEntity);
        response.Content.Headers.ContentType!.MediaType.Should().Be("application/problem+json");
        (await response.Content.ReadAsStringAsync()).Should().Contain("Idempotency key reused");
    }

    [Fact]
    public async Task ANotFoundFromTheCoreIsANotFound()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Status = HttpStatusCode.NotFound;
        host.Core.Body = string.Empty;

        var response = await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Get, $"/api/v1/crawls/{Id}", cookie));

        response.StatusCode.Should().Be(HttpStatusCode.NotFound);
        host.Core.Requests.Single().RequestUri!.AbsolutePath.Should().Be($"/v1/crawls/{Id}");
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.Forbidden)]
    public async Task ACoreThatRefusesTheServerKeyIsABadGatewayNotASignOut(HttpStatusCode refusal)
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Status = refusal;

        var response = await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Get, $"/api/v1/crawls/{Id}/content", cookie));

        response.StatusCode.Should().Be(HttpStatusCode.BadGateway);
    }

    [Fact]
    public async Task AnUnreachableCoreIsABadGateway()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Unreachable = true;

        var response = await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Delete, $"/api/v1/crawls/{Id}", cookie, csrf: true));

        response.StatusCode.Should().Be(HttpStatusCode.BadGateway);
        host.Core.Requests.Single().Method.Should().Be(HttpMethod.Delete);
    }

    [Fact]
    public async Task ContentPassesTheCursorAndLimitThrough()
    {
        var (host, cookie) = await SignedInAsync();
        await using var _ = host;
        host.Core.Body = """{"items":[]}""";

        await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Get, $"/api/v1/crawls/{Id}/content?cursor=MTA&limit=3", cookie));

        host.Core.Requests.Single().RequestUri!.PathAndQuery.Should().Be($"/v1/crawls/{Id}/content?cursor=MTA&limit=3");
    }
}
