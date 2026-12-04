using FluentAssertions;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using SamoBot.Api.Contracts;
using SamoBot.Api.Controllers;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class CrawlStatusControllerTests
{
    private const int Ceiling = 777;

    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeJobLinkReader _links = new();
    private readonly CrawlStatusController _status;

    public CrawlStatusControllerTests()
    {
        _status = new CrawlStatusController(_jobs, _links)
        {
            ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() }
        };
        _status.Url = new FakeUrlHelper(_status.ControllerContext);
    }

    private CrawlJob AddJob(string mode, CrawlJobStatus status, int? maxUrls = null, int? sitemapUrls = null)
    {
        var preset = TestPresets.Settings(mode);
        var settings = preset with { MaxUrls = maxUrls ?? preset.MaxUrls ?? Ceiling };
        var job = TestJobs.From(settings, status, mode, sitemapUrls);
        _jobs.Add(job);
        return job;
    }

    private async Task<CrawlStatusDto> Status(CrawlJob job)
    {
        var result = await _status.Get(job.Token);
        return result.Should().BeOfType<OkObjectResult>().Which.Value.Should().BeOfType<CrawlStatusDto>().Subject;
    }

    private string RetryAfter => _status.Response.Headers.RetryAfter.ToString();

    [Fact]
    public async Task GetOfAnUnknownTokenReturns404() =>
        (await _status.Get(Guid.NewGuid())).Should().BeOfType<NotFoundResult>();

    [Fact]
    public async Task GetOfARunningJobReturns200WithRetryAfter()
    {
        var job = AddJob("spider", CrawlJobStatus.Running, maxUrls: 500);

        var body = await Status(job);

        (body.Status, body.Done, body.Limit, body.Mode, body.JobId).Should().Be(("running", false, 500, "spider", 5));
        RetryAfter.Should().Be("2");
    }

    [Fact]
    public async Task GetCarriesTheSettingsOfTheJobAsStringsAndNumbers()
    {
        var job = AddJob("site", CrawlJobStatus.Running, sitemapUrls: 40);

        var body = await Status(job);

        body.Settings.Should().Be(new CrawlSettingsDto(null, Ceiling, 5, false, true, "wwwvariant", "progress"));
    }

    [Fact]
    public async Task GetOfASiteJobReportsDiscoveringUntilItsSitemapsAreSeededThenRunning()
    {
        var unseeded = await Status(AddJob("site", CrawlJobStatus.Running));
        var seeded = await Status(AddJob("site", CrawlJobStatus.Running, sitemapUrls: 40));

        (unseeded.Status, unseeded.Done, unseeded.Sitemap).Should().Be(("discovering", false, (CrawlSitemapDto?)null));
        (seeded.Status, seeded.Done, seeded.Sitemap).Should().Be(("running", false, new CrawlSitemapDto(true, 40)));
    }

    [Fact]
    public async Task GetOfASeededSiteJobWithoutASitemapReportsThatNoneWasFound()
    {
        var body = await Status(AddJob("site", CrawlJobStatus.Running, sitemapUrls: 0));

        body.Sitemap.Should().Be(new CrawlSitemapDto(false, 0));
    }

    [Fact]
    public async Task GetOfAPausedJobIsStillRunningAndPolled()
    {
        var body = await Status(AddJob("spider", CrawlJobStatus.Paused));

        (body.Status, body.Done).Should().Be(("running", false));
        RetryAfter.Should().Be("2");
    }

    [Fact]
    public async Task GetOfACancelledJobIsDoneWithoutRetryAfter()
    {
        var body = await Status(AddJob("spider", CrawlJobStatus.Cancelled));

        (body.Status, body.Done, body.Error).Should().Be(("cancelled", true, (string?)null));
        _status.Response.Headers.ContainsKey("Retry-After").Should().BeFalse();
    }

    [Fact]
    public async Task GetOfACancelledPageJobSaysItWasCancelled()
    {
        var body = await Status(AddJob("page", CrawlJobStatus.Cancelled));

        (body.Status, body.Done, body.Error).Should().Be(("cancelled", true, "The crawl was cancelled"));
    }

    [Fact]
    public async Task GetOfAJobWithAUrlCapReportsItAsTheLimitWhateverItsMode()
    {
        var job = AddJob("site", CrawlJobStatus.Running, maxUrls: 50_000, sitemapUrls: 40);

        (await Status(job)).Limit.Should().Be(50_000);
    }

    [Fact]
    public async Task GetOfAJobThatShowsAPageResultHasNoLimit()
    {
        var job = AddJob("page", CrawlJobStatus.Running);

        (await Status(job)).Limit.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedSiteJobCarriesItsLimitAndSitemapAndHasNoRetryAfter()
    {
        var job = AddJob("site", CrawlJobStatus.Completed, sitemapUrls: 40);

        var body = await Status(job);

        (body.Status, body.Done, body.Limit, body.Sitemap, body.Result).Should().Be(("completed", true, (int?)Ceiling, new CrawlSitemapDto(true, 40), (CrawlResultDto?)null));
        _status.Response.Headers.ContainsKey("Retry-After").Should().BeFalse();
    }

    [Fact]
    public async Task GetOfACompletedPageJobCarriesItsResultWithTheUrlsOfTheTwoPageActions()
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Indexed, StatusCode = 200, Title = "Home" });

        var body = await Status(job);

        var markdown = FakeUrlHelper.Path("Pages", "GetMarkdown", new { id = 31 });
        var content = FakeUrlHelper.Path("Pages", "GetContent", new { id = 31 });
        body.Result.Should().Be(new CrawlResultDto(31, "https://a.example/", "Home", 200, true, null, markdown, content));
        body.Error.Should().BeNull();
    }

    [Theory]
    [InlineData(LinkState.Parsing)]
    [InlineData(LinkState.Indexing)]
    public async Task GetOfACompletedPageJobWhoseLinkIsStillBeingIndexedIsNotDoneAndHasNoResult(LinkState state)
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = state, StatusCode = 200 });

        var body = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("running", false, (CrawlResultDto?)null, (string?)null));
        RetryAfter.Should().Be("2");
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWhoseOnlyLinkRedirectedElsewhereSaysSo()
    {
        var job = AddJob("site", CrawlJobStatus.Completed, sitemapUrls: 0);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });

        var body = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("completed", true, (CrawlResultDto?)null, LinkReasons.OffSiteRedirect));
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWithSeveralLinksHasNoError()
    {
        var job = AddJob("site", CrawlJobStatus.Completed, sitemapUrls: 1);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });
        _links.Links.Add(new JobLinkFacts { Id = 32, Url = "https://www.a.example/", State = LinkState.Indexed, StatusCode = 200 });

        (await Status(job)).Error.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWithADepthOfZeroNeverShowsAPageAsTheResult()
    {
        var settings = TestPresets.Settings("site") with { MaxDepth = 0, MaxUrls = Ceiling };
        var job = TestJobs.From(settings, CrawlJobStatus.Completed, "site", sitemapUrls: 2);
        _jobs.Add(job);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Indexed, StatusCode = 200 });
        _links.Links.Add(new JobLinkFacts { Id = 32, Url = "https://a.example/b", State = LinkState.Indexed, StatusCode = 200 });

        var body = await Status(job);

        (body.Status, body.Result).Should().Be(("completed", (CrawlResultDto?)null));
    }

    [Fact]
    public async Task GetOfACompletedPageJobWithNoStoredPageIsFailedWithTheReason()
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "robots" });

        var body = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("failed", true, (CrawlResultDto?)null, "robots.txt disallows this page"));
    }

    [Fact]
    public async Task GetCountsTheLinksOfTheJob()
    {
        var job = AddJob("spider", CrawlJobStatus.Running);
        var counts = new Dictionary<LinkState, int>
        {
            [LinkState.Queued] = 4, [LinkState.Fetching] = 1, [LinkState.Indexed] = 3, [LinkState.NotIndexed] = 1, [LinkState.Failed] = 2, [LinkState.Skipped] = 1
        };
        _links.Summaries[5] = new JobLinkSummary(counts, []);

        (await Status(job)).Counts.Should().Be(new CrawlCountsDto(12, 7, 4, 3, 2, 1));
    }
}
