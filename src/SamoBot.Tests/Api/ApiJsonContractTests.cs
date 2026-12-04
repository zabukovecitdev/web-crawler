using System.Text.Json;
using FluentAssertions;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class ApiJsonContractTests
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    private static readonly string[] SettingsFields =
        ["maxDepth", "maxUrls", "maxRedirects", "followExternalLinks", "seedFromSitemap", "redirectScope", "result"];

    private static JsonElement Serialize<T>(T value) => JsonSerializer.SerializeToElement(value, Web);

    [Fact]
    public void CrawlJobMatchesTheDtoTypeWithARealSeedArray()
    {
        var job = CrawlJob.Create(NewCrawlJob.Custom("u1", ["https://a.example/", "https://b.example/x"], 2, 10, false), TestData.Now).Value;

        var json = Serialize(CrawlJobDto.From(job));

        json.GetProperty("status").GetString().Should().Be("Pending");
        json.GetProperty("mode").GetString().Should().Be("custom");
        json.GetProperty("token").GetGuid().Should().Be(job.Token);
        json.GetProperty("host").GetString().Should().Be("a.example");
        json.GetProperty("seedUrls").EnumerateArray().Select(e => e.GetString()).Should().Equal("https://a.example/", "https://b.example/x");
        json.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(
            "id", "token", "mode", "status", "host", "seedUrls", "maxDepth", "maxUrls", "settings", "useJsRendering",
            "createdAt", "startedAt", "completedAt", "links");
        json.GetProperty("settings").EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(SettingsFields);
        json.GetProperty("links").EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(
            "total", "queued", "fetching", "retrying", "parsing", "indexing", "indexed", "notIndexed", "skipped", "failed", "problems");
    }

    [Fact]
    public void CrawlStatusCarriesTheSettingsWithEnumsAsLowerCaseStrings()
    {
        var job = TestJobs.From(TestPresets.Settings("page"), CrawlJobStatus.Running, "page");

        var json = Serialize(CrawlStatusDto.From(job, new CrawlStatus("running", false, null, null), JobLinkSummary.Empty, null));

        json.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(
            "token", "jobId", "mode", "url", "status", "done", "createdAt", "startedAt", "completedAt", "counts", "limit",
            "settings", "sitemap", "result", "error");
        var settings = json.GetProperty("settings");
        settings.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(SettingsFields);
        (settings.GetProperty("redirectScope").GetString(), settings.GetProperty("result").GetString()).Should().Be(("anyhost", "page"));
    }

    [Fact]
    public void CrawlModesListTheLimitsAndEveryModeWithItsSettingsAndOverridableNames()
    {
        var json = Serialize(CrawlModesDto.From(TestPresets.Fresh(), new CrawlLimits()));

        json.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo("limits", "modes");
        json.GetProperty("limits").EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo("maxUrlsPerJob", "maxLinkLimit", "maxDepth");
        var modes = json.GetProperty("modes").EnumerateArray().ToList();
        modes.Select(mode => mode.GetProperty("name").GetString()).Should().Equal("page", "site", "spider");
        modes[0].EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo("name", "title", "line", "settings", "overridable");
        modes[2].GetProperty("overridable").EnumerateArray().Select(name => name.GetString()).Should().Equal("maxDepth", "linkLimit", "followExternalLinks");
    }

    [Fact]
    public void JobPageHasAStringStatusAndTheFieldsTheDashboardReads()
    {
        var json = Serialize(new JobPage { Id = 1, Host = "a.example", Url = "https://a.example/", Status = UrlStatus.InFlight, Depth = 1 });

        json.GetProperty("status").GetString().Should().Be("InFlight");
        json.EnumerateObject().Select(p => p.Name).Should().Contain(
            ["id", "host", "url", "normalizedUrl", "status", "crawlJobId", "depth", "useJsRendering"]);
    }

    [Fact]
    public void StoredEventIsFlatAndCarriesTheCursorId()
    {
        var json = Serialize(CrawlEventEnvelope.Build(3, 1, "FetchStarted", TestData.Now, """{"url":"https://a.example/","depth":2}"""));

        json.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo("id", "crawlJobId", "eventType", "at", "url", "depth");
        json.GetProperty("id").GetInt64().Should().Be(3);
        json.GetProperty("depth").GetInt32().Should().Be(2);
    }

    [Fact]
    public void ProgressMatchesTheTypeScriptShape()
    {
        var json = Serialize(CrawlProgress.From(new JobProgressData { JobId = 1, Status = "Running" }, TestData.Now));

        json.EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(
            "jobId", "status", "crawled", "queued", "inFlight", "failed", "maxUrls", "currentUrl", "currentDepth", "crawlDelayMs",
            "delaySource", "nextRequestAt", "avgResponseMs", "maxResponseMs", "pagesPerMinute", "startedAt", "statusCounts");
        json.GetProperty("statusCounts").EnumerateObject().Select(p => p.Name).Should().BeEquivalentTo(
            "ok", "redirect", "clientError", "serverError");
    }
}
