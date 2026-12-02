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
    private const string StatusPath = "/CrawlStatus/Get/";

    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeJobLinkReader _links = new();
    private readonly FakeUrlFrontier _frontier = new();
    private readonly CrawlsController _controller;
    private readonly CrawlStatusController _status;

    public CrawlsControllerTests()
    {
        var limits = new CrawlLimits { MaxUrlsPerJob = 777 };
        var service = new CrawlJobService(_jobs, _frontier, new FakeEventPublisher(), new SiteSeeder(new FakeSitemapStore(), new FakeSiteSeedStore(), new FakeEventPublisher()), new FakeTimeProvider(TestData.Now), limits);
        _controller = new CrawlsController(service, TestPresets.Fresh(), limits);
        _status = new CrawlStatusController(_jobs, _links);
        Wire(_controller);
        Wire(_status);
    }

    private static void Wire(ControllerBase controller)
    {
        controller.ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() };
        controller.Url = new FakeUrlHelper(controller.ControllerContext);
    }

    private static CreateCrawlRequest Request(string mode, string url = "https://a.example/", int? linkLimit = null, int? maxDepth = null) =>
        new() { Mode = mode, Url = url, LinkLimit = linkLimit, MaxDepth = maxDepth };

    private CrawlJob AddJob(string mode, CrawlJobStatus status, int? maxUrls = null)
    {
        var settings = TestPresets.Settings(mode) with { MaxUrls = maxUrls ?? TestPresets.Settings(mode).MaxUrls };
        var job = TestJobs.From(settings, status, mode);
        _jobs.Add(job);
        return job;
    }

    private async Task<CrawlStatusDto> Status(CrawlJob job)
    {
        var result = await _status.Get(job.Token);
        return result.Should().BeOfType<OkObjectResult>().Which.Value.Should().BeOfType<CrawlStatusDto>().Subject;
    }

    private static ValidationProblemDetails Problem(IActionResult result) =>
        result.Should().BeOfType<BadRequestObjectResult>().Which.Value.Should().BeOfType<ValidationProblemDetails>().Subject;

    [Fact]
    public async Task CreateOfASiteCrawlReportsItAsDiscoveringUntilItsSitemapsAreSeeded()
    {
        var result = await _controller.Create(Request("site"));

        var body = result.Should().BeOfType<AcceptedAtActionResult>().Which.Value.Should().BeOfType<CrawlStartedDto>().Subject;
        (body.Mode, body.Status).Should().Be(("site", "discovering"));
    }

    [Fact]
    public async Task CreateReturns202WithTheTokenAndTheLocationOfTheStatusAction()
    {
        var result = await _controller.Create(Request("page"));

        var accepted = result.Should().BeOfType<AcceptedAtActionResult>().Subject;
        var body = accepted.Value.Should().BeOfType<CrawlStartedDto>().Subject;
        (body.Mode, body.Status).Should().Be(("page", "running"));
        body.Token.Should().NotBeEmpty();
        body.StatusUrl.Should().Be($"{StatusPath}{body.Token}");
        (accepted.ActionName, accepted.ControllerName).Should().Be(("Get", "CrawlStatus"));
        _frontier.AddedSeeds.Should().NotBeEmpty();
    }

    [Theory]
    [InlineData("page", null, 777, false)]
    [InlineData("site", null, 777, false)]
    [InlineData("spider", null, 500, true)]
    [InlineData("spider", 20, 20, true)]
    [InlineData("spider", 5_000, 777, true)]
    public async Task CreateStoresTheSettingsOfThePresetAndCapsTheUrlLimit(string mode, int? linkLimit, int maxUrls, bool external)
    {
        await _controller.Create(Request(mode, linkLimit: linkLimit));

        var job = _jobs.Saved.Should().ContainSingle().Subject;
        (job.Mode, job.Settings.MaxUrls, job.Settings.FollowExternalLinks).Should().Be((mode, maxUrls, external));
    }

    [Fact]
    public async Task CreateOfAWholeSiteWithADepthStoresBothTheSitemapSeedingAndTheDepth()
    {
        await _controller.Create(Request("site", maxDepth: 2));

        var job = _jobs.Saved.Should().ContainSingle().Subject;
        (job.Mode, job.Settings.MaxDepth, job.Settings.SeedFromSitemap).Should().Be(("site", 2, true));
    }

    [Theory]
    [InlineData("page", "http://localhost/", "url")]
    [InlineData("page", "", "url")]
    [InlineData("crawl", "https://a.example/", "mode")]
    public async Task CreateReturns400ForAnInvalidUrlOrMode(string mode, string url, string field)
    {
        var result = await _controller.Create(Request(mode, url));

        Problem(result).Errors.Keys.Should().Equal(field);
    }

    [Theory]
    [InlineData("site", 0)]
    [InlineData("spider", 10_001)]
    public async Task CreateReturns400ForALimitThatDoesNotFit(string mode, int linkLimit)
    {
        var result = await _controller.Create(Request(mode, linkLimit: linkLimit));

        Problem(result).Errors.Keys.Should().Equal("linkLimit");
        _frontier.AddedSeeds.Should().BeEmpty();
    }

    [Fact]
    public async Task CreateReturnsEveryProblemOfTheRequestInOneAnswer()
    {
        var result = await _controller.Create(Request("page", "http://localhost/", linkLimit: 5, maxDepth: 99));

        Problem(result).Errors.Keys.Should().BeEquivalentTo("url", "linkLimit", "maxDepth");
    }

    [Fact]
    public async Task CreateReturns400ForAnOverrideOfALockedSettingAndNamesTheField()
    {
        var result = await _controller.Create(Request("page", linkLimit: 5));

        var errors = Problem(result).Errors;
        errors.Keys.Should().Equal("linkLimit");
        errors["linkLimit"].Should().ContainSingle().Which.Should().Contain("cannot be changed in the page mode");
        _jobs.Saved.Should().BeEmpty();
    }

    [Fact]
    public async Task CreateCancelsTheJobItInsertedWhenStartingFails()
    {
        _frontier.AddSeedsFails = true;

        var act = () => _controller.Create(Request("spider"));

        await act.Should().ThrowAsync<InvalidOperationException>();
        _jobs.Saved.Should().ContainSingle().Which.Status.Should().Be(CrawlJobStatus.Cancelled);
    }

    [Fact]
    public async Task GetOfAnUnknownTokenReturns404() =>
        (await _status.Get(Guid.NewGuid())).Should().BeOfType<NotFoundResult>();

    [Fact]
    public async Task GetOfARunningJobReturns200WithRetryAfter()
    {
        var job = AddJob("spider", CrawlJobStatus.Running, maxUrls: 500);

        var body = await Status(job);

        (body.Status, body.Done, body.Limit, body.Mode, body.JobId).Should().Be(("running", false, 500, "spider", 5));
        _status.Response.Headers.RetryAfter.ToString().Should().Be("2");
    }

    [Fact]
    public async Task GetCarriesTheSettingsOfTheJobAsStringsAndNumbers()
    {
        var job = AddJob("site", CrawlJobStatus.Running);

        var body = await Status(job);

        body.Settings.Should().Be(new CrawlSettingsDto(null, null, 5, false, true, "wwwvariant", "progress"));
    }

    [Fact]
    public async Task GetOfAJobWithAUrlCapReportsItAsTheLimitWhateverItsMode()
    {
        var job = AddJob("site", CrawlJobStatus.Running, maxUrls: 50_000);

        (await Status(job)).Limit.Should().Be(50_000);
    }

    [Fact]
    public async Task GetOfAJobThatShowsAPageResultHasNoLimit()
    {
        var job = AddJob("page", CrawlJobStatus.Running, maxUrls: 50_000);

        (await Status(job)).Limit.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedJobHasNoRetryAfter()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);

        var body = await Status(job);

        (body.Status, body.Done, body.Limit, body.Sitemap, body.Result).Should().Be(("completed", true, (int?)null, (CrawlSitemapDto?)null, (CrawlResultDto?)null));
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
        _status.Response.Headers.RetryAfter.ToString().Should().Be("2");
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWhoseOnlyLinkRedirectedElsewhereSaysSo()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });

        var body = await Status(job);

        (body.Status, body.Done, body.Result, body.Error).Should().Be(("completed", true, (CrawlResultDto?)null, LinkReasons.OffSiteRedirect));
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWithSeveralLinksHasNoError()
    {
        var job = AddJob("site", CrawlJobStatus.Completed);
        _links.Links.Add(new JobLinkFacts { Id = 31, Url = "https://a.example/", State = LinkState.Skipped, FailReason = "redirect", StatusCode = 301 });
        _links.Links.Add(new JobLinkFacts { Id = 32, Url = "https://www.a.example/", State = LinkState.Indexed, StatusCode = 200 });

        (await Status(job)).Error.Should().BeNull();
    }

    [Fact]
    public async Task GetOfACompletedSiteJobWithADepthOfZeroNeverShowsAPageAsTheResult()
    {
        var job = TestJobs.From(TestPresets.Settings("site") with { MaxDepth = 0 }, CrawlJobStatus.Completed, "site");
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
