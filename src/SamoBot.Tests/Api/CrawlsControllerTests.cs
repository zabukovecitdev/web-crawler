using FluentAssertions;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Api.Contracts;
using SamoBot.Api.Controllers;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class CrawlsControllerTests
{
    private const string StatusPath = "/CrawlStatus/Get/";

    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeUrlFrontier _frontier = new();
    private readonly CrawlsController _controller;

    public CrawlsControllerTests()
    {
        var limits = new CrawlLimits { MaxUrlsPerJob = 777 };
        var service = new CrawlJobService(_jobs, _frontier, new FakeEventPublisher(), new FakeTimeProvider(TestData.Now), limits);
        _controller = new CrawlsController(service, TestPresets.Fresh(), limits);
        Wire(_controller);
    }

    private static void Wire(ControllerBase controller)
    {
        controller.ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() };
        controller.Url = new FakeUrlHelper(controller.ControllerContext);
    }

    private static CreateCrawlRequest Request(string mode, string url = "https://a.example/", int? linkLimit = null, int? maxDepth = null) =>
        new() { Mode = mode, Url = url, LinkLimit = linkLimit, MaxDepth = maxDepth };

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
    public async Task CreateOfASpiderCrawlStoresTheFollowExternalLinksOverride()
    {
        await _controller.Create(Request("spider") with { FollowExternalLinks = false });

        _jobs.Saved.Should().ContainSingle().Which.Settings.FollowExternalLinks.Should().BeFalse();
    }

    [Fact]
    public async Task CreateReturns400ForAFollowExternalLinksOverrideOfAModeThatLocksIt()
    {
        var result = await _controller.Create(Request("site") with { FollowExternalLinks = true });

        Problem(result).Errors.Keys.Should().Equal("followExternalLinks");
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
}
