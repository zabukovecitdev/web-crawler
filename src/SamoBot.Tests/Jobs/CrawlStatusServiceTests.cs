using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Jobs;

public class CrawlStatusServiceTests
{
    private static readonly DateTimeOffset Now = TestData.Now;

    private static readonly CrawlSettings Page = TestPresets.Settings("page");
    private static readonly CrawlSettings Site = TestPresets.Settings("site") with { MaxUrls = 50_000 };
    private static readonly CrawlSettings Spider = TestPresets.Settings("spider");

    private static JobLinkFacts Link(LinkState state, string? reason = null, int? statusCode = 200) =>
        new() { Id = 9, Url = "https://a.example/", State = state, FailReason = reason, StatusCode = statusCode };

    private static CrawlStatus Describe(CrawlSettings settings, CrawlJobStatus status, JobLinkFacts? link = null, SitemapSeeding? sitemap = null) =>
        CrawlStatusService.Describe(TestJobs.From(settings, status), link, sitemap);

    [Theory]
    [InlineData(CrawlJobStatus.Draft, "queued", false)]
    [InlineData(CrawlJobStatus.Pending, "queued", false)]
    [InlineData(CrawlJobStatus.Running, "running", false)]
    [InlineData(CrawlJobStatus.Paused, "running", false)]
    [InlineData(CrawlJobStatus.Completed, "completed", true)]
    [InlineData(CrawlJobStatus.Cancelled, "cancelled", true)]
    public void AJobMapsItsStatusToAWordAndDone(CrawlJobStatus status, string word, bool done)
    {
        var result = Describe(Spider, status);

        (result.Word, result.Done, result.Error).Should().Be((word, done, (string?)null));
    }

    [Fact]
    public void AJobThatSeedsFromTheSitemapIsDiscoveringWhileItsSitemapsAreNotSeeded()
    {
        var result = Describe(Site, CrawlJobStatus.Running, sitemap: new SitemapSeeding(false, 0));

        (result.Word, result.Done).Should().Be(("discovering", false));
    }

    [Fact]
    public void AJobThatSeedsFromTheSitemapIsRunningOnceItsSitemapsAreSeeded()
    {
        var result = Describe(Site, CrawlJobStatus.Running, sitemap: new SitemapSeeding(true, 12));

        result.Word.Should().Be("running");
        result.Sitemap.Should().Be(new SitemapSeeding(true, 12));
    }

    [Fact]
    public void AJobThatSeedsFromTheSitemapWithoutSeedingStateIsJustRunning() =>
        Describe(Site, CrawlJobStatus.Running).Word.Should().Be("running");

    [Fact]
    public void AJobThatDoesNotSeedFromTheSitemapIsNeverDiscovering() =>
        Describe(Spider, CrawlJobStatus.Running, sitemap: new SitemapSeeding(false, 0)).Word.Should().Be("running");

    [Theory]
    [InlineData(LinkState.Indexed)]
    [InlineData(LinkState.NotIndexed)]
    public void ACompletedPageResultJobWithAStoredPageIsCompleted(LinkState state)
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(state));

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Theory]
    [InlineData(LinkState.Parsing)]
    [InlineData(LinkState.Indexing)]
    public void ACompletedPageResultJobWhoseLinkIsStillBeingParsedOrIndexedIsNotDone(LinkState state)
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(state));

        (result.Word, result.Done, result.Error).Should().Be(("running", false, (string?)null));
    }

    [Fact]
    public void ACompletedJobWhoseOnlyLinkRedirectedElsewhereHasAnError()
    {
        var result = Describe(Site, CrawlJobStatus.Completed, Link(LinkState.Skipped, "redirect", 301));

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, LinkReasons.OffSiteRedirect));
    }

    [Fact]
    public void ACompletedPageResultJobWithoutALinkHasNoPageToShow()
    {
        var result = Describe(Page, CrawlJobStatus.Completed);

        (result.Word, result.Done, result.Error).Should().Be(("failed", true, "No page was stored"));
    }

    [Theory]
    [InlineData(LinkState.Skipped, "robots", 0, "robots.txt disallows this page")]
    [InlineData(LinkState.Failed, "http-404", 404, "HTTP 404")]
    [InlineData(LinkState.Failed, null, 404, "HTTP 404")]
    [InlineData(LinkState.Failed, "timeout", 0, "Timed out")]
    [InlineData(LinkState.Skipped, "blocked-address", 0, "The address is private or reserved")]
    public void ACompletedPageResultJobWhoseLinkStoredNothingFailsWithTheReason(LinkState state, string? reason, int code, string error)
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(state, reason, code));

        (result.Word, result.Done, result.Error).Should().Be(("failed", true, error));
    }

    [Fact]
    public void ACancelledPageResultJobSaysItWasCancelled() =>
        Describe(Page, CrawlJobStatus.Cancelled).Error.Should().Be("The crawl was cancelled");

    private static readonly CrawlSettings DeeperAnyHost = new() { MaxDepth = 2, MaxUrls = 100, RedirectScope = RedirectScope.AnyHost };
    private static readonly CrawlSettings DeeperSameHost = new() { MaxDepth = 2, MaxUrls = 100 };

    [Fact]
    public void ACompletedProgressResultJobWithoutALinkIsJustCompleted()
    {
        var result = Describe(DeeperSameHost, CrawlJobStatus.Completed);

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Fact]
    public void ACompletedProgressResultJobWhoseLinkIsBeingIndexedIsDone()
    {
        var result = Describe(DeeperSameHost, CrawlJobStatus.Completed, Link(LinkState.Indexing));

        (result.Word, result.Done).Should().Be(("completed", true));
    }

    [Fact]
    public void ACancelledProgressResultJobHasNoMessage() =>
        Describe(DeeperSameHost, CrawlJobStatus.Cancelled).Error.Should().BeNull();

    [Fact]
    public void ACompletedJobWhoseOnlyLinkRedirectedDoesNotComplainWhenRedirectsMayLeaveTheHost()
    {
        var result = Describe(DeeperAnyHost, CrawlJobStatus.Completed, Link(LinkState.Skipped, "redirect", 301));

        result.Error.Should().BeNull();
    }

    [Fact]
    public void ACompletedJobWhoseOnlyLinkRedirectedSaysSoWhenRedirectsMustStayOnTheHost()
    {
        var result = Describe(DeeperSameHost, CrawlJobStatus.Completed, Link(LinkState.Skipped, "redirect", 301));

        result.Error.Should().Be(LinkReasons.OffSiteRedirect);
    }

    [Fact]
    public void SeedingOfReportsTheSeedingStateOfAJobThatSeedsFromTheSitemapOnly()
    {
        var seeds = new CrawlSettings { SeedFromSitemap = true };
        var seeded = new CrawlJob { Settings = seeds, SitemapSeededAt = Now, SitemapUrlCount = 40 };

        CrawlStatusService.SeedingOf(seeded).Should().Be(new SitemapSeeding(true, 40));
        CrawlStatusService.SeedingOf(new CrawlJob { Settings = seeds }).Should().Be(new SitemapSeeding(false, 0));
        CrawlStatusService.SeedingOf(new CrawlJob()).Should().BeNull();
    }

    [Fact]
    public void ASiteJobWithADepthOfZeroIsNeverAPageResultJob()
    {
        var result = Describe(Site with { MaxDepth = 0 }, CrawlJobStatus.Completed);

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Fact]
    public void APageResultJobWhoseRedirectWasRejectedFailsWithItsOwnSentence()
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(LinkState.Failed, Redirected.Rejected, 301));

        result.Word.Should().Be("failed");
        result.Error.Should().Contain("redirect limit").And.NotContain("Too many redirects");
    }

    [Fact]
    public void TheOffSiteSentenceDoesNotNameASiteCrawl() =>
        LinkReasons.OffSiteRedirect.Should().NotContain("site crawl");
}
