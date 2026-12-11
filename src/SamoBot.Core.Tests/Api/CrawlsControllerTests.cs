using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using FluentAssertions;
using SamoBot.Core.Api.Controllers;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Api;

public class CrawlsControllerTests
{
    private static object Body(string scope = "page") => new { conversationId = "conv-1", url = "https://a.example/", scope };

    private static async Task<JsonElement> Json(HttpResponseMessage response) =>
        JsonSerializer.Deserialize<JsonElement>(await response.Content.ReadAsStringAsync());

    [Fact]
    public async Task PostStartsACrawlAndPointsAtIt()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await host.Client.PostAsJsonAsync("/v1/crawls", Body());

        response.StatusCode.Should().Be(HttpStatusCode.Accepted);
        var json = await Json(response);
        var id = json.GetProperty("id").GetGuid();
        response.Headers.Location!.ToString().Should().Be($"/v1/crawls/{id}");
        json.GetProperty("status").GetString().Should().Be("running");
        json.GetProperty("done").GetBoolean().Should().BeFalse();
        json.GetProperty("scope").GetString().Should().Be("page");
        json.GetProperty("links").GetProperty("content").GetString().Should().Be($"/v1/crawls/{id}/content");
        json.GetProperty("progress").GetProperty("excludedBy").ValueKind.Should().Be(JsonValueKind.Object);
    }

    [Fact]
    public async Task PostAgainReplaysTheCrawl()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var first = await Json(await host.Client.PostAsJsonAsync("/v1/crawls", Body()));

        var response = await host.Client.PostAsJsonAsync("/v1/crawls", Body());

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        response.Headers.GetValues(CrawlsController.ReplayedHeader).Should().Equal("true");
        (await Json(response)).GetProperty("id").GetGuid().Should().Be(first.GetProperty("id").GetGuid());
    }

    [Fact]
    public async Task PostWithOtherOptionsIs422WithTheExistingCrawl()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var first = await Json(await host.Client.PostAsJsonAsync("/v1/crawls", Body()));

        var response = await host.Client.PostAsJsonAsync("/v1/crawls", Body("site"));

        response.StatusCode.Should().Be(HttpStatusCode.UnprocessableEntity);
        var json = await Json(response);
        json.GetProperty("crawl").GetProperty("id").GetGuid().Should().Be(first.GetProperty("id").GetGuid());
    }

    [Fact]
    public async Task PostOfAnInvalidRequestIs400WithTheFieldErrors()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await host.Client.PostAsJsonAsync("/v1/crawls", new { url = "ftp://x" });

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
        var errors = (await Json(response)).GetProperty("errors");
        errors.TryGetProperty("conversationId", out _).Should().BeTrue();
        errors.TryGetProperty("url", out _).Should().BeTrue();
    }

    [Fact]
    public async Task PostWithTooManyActiveCrawlsIs429()
    {
        await using var host = await CrawlApiHost.StartAsync();
        host.Jobs.ActiveCount = 99;

        (await host.Client.PostAsJsonAsync("/v1/crawls", Body())).StatusCode.Should().Be(HttpStatusCode.TooManyRequests);
    }

    [Fact]
    public async Task EveryEndpointNeedsTheKey()
    {
        await using var host = await CrawlApiHost.StartAsync();
        host.Client.DefaultRequestHeaders.Remove("X-Api-Key");

        (await host.Client.PostAsJsonAsync("/v1/crawls", Body())).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
        (await host.Client.GetAsync($"/v1/crawls/{Guid.NewGuid()}")).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }

    [Fact]
    public async Task GetOfARunningCrawlAsksTheClientToComeBack()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.Page());

        var response = await host.Client.GetAsync($"/v1/crawls/{job.Token}");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        response.Headers.RetryAfter!.Delta.Should().Be(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task GetOfAFailedCrawlHasTheReasonAndNoRetryAfter()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Failed));
        host.Results.CurrentProgress = new CrawlProgress { LastReason = "robots" };

        var response = await host.Client.GetAsync($"/v1/crawls/{job.Token}");

        response.Headers.RetryAfter.Should().BeNull();
        var json = await Json(response);
        json.GetProperty("done").GetBoolean().Should().BeTrue();
        json.GetProperty("error").GetString().Should().Contain("robots.txt");
    }

    [Fact]
    public async Task UnknownCrawlsAre404()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var id = Guid.NewGuid();

        (await host.Client.GetAsync($"/v1/crawls/{id}")).StatusCode.Should().Be(HttpStatusCode.NotFound);
        (await host.Client.GetAsync($"/v1/crawls/{id}/content")).StatusCode.Should().Be(HttpStatusCode.NotFound);
        (await host.Client.DeleteAsync($"/v1/crawls/{id}")).StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    [Fact]
    public async Task ContentReturnsThePagesAndTheCursor()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        host.Results.Stored.AddRange([FakeCrawlResults.Page(1, "# One"), FakeCrawlResults.Page(2, "# Two")]);

        var first = await Json(await host.Client.GetAsync($"/v1/crawls/{job.Token}/content?limit=1"));
        var cursor = first.GetProperty("nextCursor").GetString();
        var second = await Json(await host.Client.GetAsync($"/v1/crawls/{job.Token}/content?limit=1&cursor={cursor}"));

        first.GetProperty("items")[0].GetProperty("markdown").GetString().Should().Be("# One");
        second.GetProperty("items")[0].GetProperty("markdown").GetString().Should().Be("# Two");
    }

    [Fact]
    public async Task ContentWithAForeignCursorIs400()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.Page());

        (await host.Client.GetAsync($"/v1/crawls/{job.Token}/content?cursor=!!")).StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task DeleteCancelsTheCrawl()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.Page());

        var json = await Json(await host.Client.DeleteAsync($"/v1/crawls/{job.Token}"));

        json.GetProperty("status").GetString().Should().Be("cancelled");
    }
}
