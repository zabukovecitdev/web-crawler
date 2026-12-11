using System.Net;
using System.Text.Json;
using FluentAssertions;
using SamoBot.Core.Api.Authentication;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Api;

public class CrawlListControllerTests
{
    private static CrawlJob OwnedJob(string url) =>
        CrawlJob.Create(TestJobs.Spec(url), ApiKeyAuthenticationHandler.Owner, TestData.Now, TestJobs.Limits.Retention);

    private static async Task<JsonElement> Json(HttpResponseMessage response) =>
        JsonSerializer.Deserialize<JsonElement>(await response.Content.ReadAsStringAsync());

    [Fact]
    public async Task ListShowsTheCrawlsOfTheKeyNewestFirstWithACursor()
    {
        await using var host = await CrawlApiHost.StartAsync();
        host.Jobs.Add(OwnedJob("https://a.example/old"));
        var newest = host.Jobs.Add(OwnedJob("https://a.example/new"));
        host.Jobs.Add(TestJobs.Page("https://b.example/"));

        var response = await host.Client.GetAsync("/v1/crawls?limit=1");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var json = await Json(response);
        var item = json.GetProperty("items").EnumerateArray().Single();
        item.GetProperty("id").GetGuid().Should().Be(newest.Token);
        item.GetProperty("url").GetString().Should().Be("https://a.example/new");
        item.GetProperty("status").GetString().Should().Be("running");
        item.GetProperty("links").GetProperty("self").GetString().Should().Be($"/v1/crawls/{newest.Token}");
        json.GetProperty("nextCursor").GetString().Should().Be(ContentCursor.Encode(newest.Id));
    }

    [Fact]
    public async Task AnInvalidCursorIs400()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await host.Client.GetAsync("/v1/crawls?cursor=%25%25");

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
        (await Json(response)).GetProperty("title").GetString().Should().Be("Invalid cursor");
    }

    [Fact]
    public async Task ListingNeedsTheKey()
    {
        await using var host = await CrawlApiHost.StartAsync();
        host.Client.DefaultRequestHeaders.Remove("X-Api-Key");

        (await host.Client.GetAsync("/v1/crawls")).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }
}
