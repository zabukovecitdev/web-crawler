using FluentAssertions;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Api.Contracts;
using SamoBot.Api.Controllers;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class CrawlsControllerTests
{
    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeJobLinkReader _links = new();
    private readonly FakeUrlFrontier _frontier = new();
    private readonly CrawlsController _controller;
    private readonly CrawlStatusController _status;

    public CrawlsControllerTests()
    {
        var service = new CrawlJobService(_jobs, _frontier, new FakeEventPublisher(), new SiteSeeder(new FakeSitemapStore(), new FakeSiteSeedStore(), new FakeEventPublisher()), new FakeTimeProvider(TestData.Now), new CrawlPresets { MaxUrlsPerJob = 777 });
        _controller = new CrawlsController(service, new CrawlPresets { MaxUrlsPerJob = 777 })
        {
            ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() }
        };
        _status = new CrawlStatusController(_jobs, _links)
        {
            ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() }
        };
    }

    private static CreateCrawlRequest Request(string mode, string url = "https://a.example/", int? linkLimit = null, int? maxDepth = null) =>
        new() { Mode = mode, Url = url, LinkLimit = linkLimit, MaxDepth = maxDepth };

    private CrawlJob AddJob(string mode, CrawlJobStatus status, int? maxUrls = null)
    {
        var request = TestPresets.Job(mode);
        var settings = request.Settings with { MaxUrls = maxUrls ?? request.Settings.MaxUrls };
        var job = CrawlJob.Create(request with { Settings = settings }, TestData.Now).Value;
        var stored = new CrawlJob
        {
            Id = 5,
            Token = job.Token,
            Mode = job.Mode,
            SeedUrls = job.SeedUrls,
            AllowedHosts = job.AllowedHosts,
            MaxDepth = job.MaxDepth,
            MaxUrls = job.MaxUrls,
            FollowExternalLinks = job.FollowExternalLinks,
            SeedFromSitemap = job.SeedFromSitemap,
            RedirectScope = job.RedirectScope,
            CreatedAt = TestData.Now
        };
        if (status == CrawlJobStatus.Running)
        {
            stored.Start(TestData.Now);
        }

        if (status == CrawlJobStatus.Completed)
        {
            stored.Complete(TestData.Now);
        }

        _jobs.Add(stored);
        return stored;
    }

    private async Task<(CrawlStatusDto Body, int Status)> Status(CrawlJob job)
    {
        var result = await _status.Get(job.Token);
        var ok = result.Should().BeOfType<OkObjectResult>().Subject;
        return (ok.Value.Should().BeOfType<CrawlStatusDto>().Subject, ok.StatusCode ?? 200);
    }

    [Fact]
    public async Task CreateOfASiteCrawlReportsItAsDiscoveringUntilItsSitemapsAreSeeded()
    {
        var result = await _controller.Create(Request("site"));

        var body = result.Should().BeOfType<AcceptedResult>().Subject.Value.Should().BeOfType<CrawlStartedDto>().Subject;
        (body.Mode, body.Status).Should().Be(("site", "discovering"));
    }

    [Fact]
    public async Task CreateReturns202WithTheTokenAndTheLocation()
    {
        var result = await _controller.Create(Request("page"));

        var accepted = result.Should().BeOfType<AcceptedResult>().Subject;
        var body = accepted.Value.Should().BeOfType<CrawlStartedDto>().Subject;
        (body.Mode, body.Status).Should().Be(("page", "running"));
        body.Token.Should().NotBeEmpty();
        body.StatusUrl.Should().Be($"/api/v1/crawls/{body.Token}");
        accepted.Location.Should().Be(body.StatusUrl);
        _frontier.AddedSeeds.Should().NotBeEmpty();
    }

    [Theory]
    [InlineData("page", null, 6, false)]
    [InlineData("site", null, 777, false)]
    [InlineData("spider", null, 500, true)]
    [InlineData("spider", 20, 20, true)]
    public async Task CreateStoresTheSettingsOfThePreset(string mode, int? linkLimit, int? maxUrls, bool external)
    {
        await _controller.Create(Request(mode, linkLimit: linkLimit));

        var job = _jobs.Saved.Should().ContainSingle().Subject;
        (job.Mode, job.MaxUrls, job.FollowExternalLinks).Should().Be((mode, maxUrls, external));
    }

    [Fact]
    public async Task CreateOfAWholeSiteWithADepthStoresBothTheSitemapSeedingAndTheDepth()
    {
        await _controller.Create(Request("site", maxDepth: 2));

        var job = _jobs.Saved.Should().ContainSingle().Subject;
        (job.Mode, job.MaxDepth, job.SeedFromSitemap).Should().Be(("site", 2, true));
    }

    [Theory]
    [InlineData("page", "http://localhost/", "url")]
    [InlineData("page", "", "url")]
    [InlineData("crawl", "https://a.example/", "mode")]
    public async Task CreateReturns400ForAnInvalidUrlOrMode(string mode, string url, string field)
    {
        var result = await _controller.Create(Request(mode, url));

        var problem = result.Should().BeOfType<BadRequestObjectResult>().Which.Value.Should().BeOfType<ValidationProblemDetails>().Subject;
        problem.Errors.Keys.Should().Equal(field);
    }

    [Theory]
    [InlineData("site", 0)]
    [InlineData("spider", 10_001)]
    public async Task CreateReturns400ForALimitThatDoesNotFit(string mode, int linkLimit)
    {
        var result = await _controller.Create(Request(mode, linkLimit: linkLimit));

        var problem = result.Should().BeOfType<BadRequestObjectResult>().Which.Value.Should().BeOfType<ValidationProblemDetails>().Subject;
        problem.Errors.Keys.Should().Equal("linkLimit");
        _frontier.AddedSeeds.Should().BeEmpty();
    }

    [Fact]
    public async Task GetOfAnUnknownTokenReturns404() =>
        (await _status.Get(Guid.NewGuid())).Should().BeOfType<NotFoundResult>();

    [Fact]
    public async Task GetOfARunningJobReturns200WithRetryAfter()
    {
        var job = AddJob("spider", CrawlJobStatus.Running, maxUrls: 500);

        var (body, _) = await Status(job);

        (body.Status, body.Done, body.Limit, body.Mode, body.JobId).Should().Be(("running", false, 500, "spider", 5));
        _status.Response.Headers.RetryAfter.ToString().Should().Be("2");
    }

    [Fact]
    public async Task GetOfAJobWithAUrlCapReportsItAsTheLimitWhateverItsMode()
    {
        var job = AddJob("site", CrawlJobStatus.Running, maxUrls: 50_000);

        var (body, _) = await Status(job);

        body.Limit.Should().Be(50_000);
    }

    [Fact]
    public async Task GetOfAJobThatShowsAPageResultHidesItsRedirectBudgetAsTheLimit()
    {
        var job = AddJob("page", CrawlJobStatus.Running);

        var (body, _) = await Status(job);

        body.Limit.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedJobHasNoRetryAfter()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);

        var (body, _) = await Status(job);

        (body.Status, body.Done, body.Limit, body.Sitemap, body.Result).Should().Be(("completed", true, (int?)null, (CrawlSitemapDto?)null, (CrawlResultDto?)null));
        _status.Response.Headers.ContainsKey("Retry-After").Should().BeFalse();
    }

    [Fact]
    public async Task GetOfACompletedPageJobCarriesItsResult()
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Indexed, StatusCode = 200, Title = "Home" });

        var (body, _) = await Status(job);

        body.Result.Should().Be(new CrawlResultDto(31, "https://a.example/", "Home", 200, true, null, "/api/v1/pages/31/markdown", "/api/v1/pages/31/content"));
        body.Error.Should().BeNull();
    }

    [Theory]
    [InlineData(LinkState.Parsing)]
    [InlineData(LinkState.Indexing)]
    public async Task GetOfACompletedPageJobWhoseLinkIsStillBeingIndexedIsNotDoneAndHasNoResult(LinkState state)
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = state, StatusCode = 200 });

        var (body, _) = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("running", false, (CrawlResultDto?)null, (string?)null));
        _status.Response.Headers.RetryAfter.ToString().Should().Be("2");
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWhoseOnlyLinkRedirectedToAnotherDomainSaysSo()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });

        var (body, _) = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("completed", true, (CrawlResultDto?)null, LinkReasons.OffSiteRedirect));
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWithSeveralLinksHasNoError()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });
        _links.Links.Add(new JobLinkFacts { Id = 32, Url = "https://www.a.example/", State = LinkState.Indexed, StatusCode = 200 });

        var (body, _) = await Status(job);

        body.Error.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedPageJobWithNoStoredPageIsFailedWithTheReason()
    {
        var job = AddJob("page", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "robots" });

        var (body, _) = await Status(job);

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

        var (body, _) = await Status(job);

        body.Counts.Should().Be(new CrawlCountsDto(12, 7, 4, 3, 2, 1));
    }
}
