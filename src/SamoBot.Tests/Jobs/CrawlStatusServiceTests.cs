using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Tests.Jobs;

public class CrawlStatusServiceTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static readonly CrawlSettings Page = new(0, 6, false, false, RedirectScope.AnyHost);
    private static readonly CrawlSettings Site = new(null, 50_000, false, true, RedirectScope.WwwVariant);
    private static readonly CrawlSettings Spider = new(3, 500, true, false, RedirectScope.SameHost);

    private static CrawlJob Job(CrawlSettings settings, CrawlJobStatus status)
    {
        var job = new CrawlJob
        {
            Id = 1,
            MaxDepth = settings.MaxDepth,
            MaxUrls = settings.MaxUrls,
            FollowExternalLinks = settings.FollowExternalLinks,
            SeedFromSitemap = settings.SeedFromSitemap,
            RedirectScope = settings.RedirectScope
        };
        switch (status)
        {
            case CrawlJobStatus.Running:
                job.Start(Now);
                break;
            case CrawlJobStatus.Paused:
                job.Start(Now);
                job.Pause(Now);
                break;
            case CrawlJobStatus.Completed:
                job.Complete(Now);
                break;
            case CrawlJobStatus.Cancelled:
                job.Cancel(Now);
                break;
        }

        return job;
    }

    private static JobLinkFacts Link(LinkState state, string? reason = null, int? statusCode = 200) =>
        new() { Id = 9, Url = "https://a.example/", State = state, FailReason = reason, StatusCode = statusCode };

    private static CrawlStatus Describe(CrawlSettings settings, CrawlJobStatus status, JobLinkFacts? link = null, SitemapSeeding? sitemap = null) =>
        CrawlStatusService.Describe(Job(settings, status), link, sitemap);

    [Theory]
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
    public void ACompletedDepthZeroJobWithAStoredPageIsCompleted(LinkState state)
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(state));

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Theory]
    [InlineData(LinkState.Parsing)]
    [InlineData(LinkState.Indexing)]
    public void ACompletedDepthZeroJobWhoseLinkIsStillBeingParsedOrIndexedIsNotDone(LinkState state)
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
    public void ACompletedDepthZeroJobWithoutALinkHasNoPageToShow()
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
    public void ACompletedDepthZeroJobWhoseLinkStoredNothingFailsWithTheReason(LinkState state, string? reason, int code, string error)
    {
        var result = Describe(Page, CrawlJobStatus.Completed, Link(state, reason, code));

        (result.Word, result.Done, result.Error).Should().Be(("failed", true, error));
    }

    [Fact]
    public void ACancelledDepthZeroJobSaysItWasCancelled() =>
        Describe(Page, CrawlJobStatus.Cancelled).Error.Should().Be("The crawl was cancelled");

    private static readonly CrawlSettings DeeperAnyHost = new(2, 100, false, false, RedirectScope.AnyHost);
    private static readonly CrawlSettings DeeperSameHost = new(2, 100, false, false, RedirectScope.SameHost);

    [Fact]
    public void ACompletedJobDeeperThanZeroWithoutALinkIsJustCompleted()
    {
        var result = Describe(DeeperSameHost, CrawlJobStatus.Completed);

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Fact]
    public void ACompletedJobDeeperThanZeroWhoseLinkIsBeingIndexedIsDone()
    {
        var result = Describe(DeeperSameHost, CrawlJobStatus.Completed, Link(LinkState.Indexing));

        (result.Word, result.Done).Should().Be(("completed", true));
    }

    [Fact]
    public void ACancelledJobDeeperThanZeroHasNoMessage() =>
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
        var seeded = new CrawlJob { SeedFromSitemap = true, SitemapSeededAt = Now, SitemapUrlCount = 40 };

        CrawlStatusService.SeedingOf(seeded).Should().Be(new SitemapSeeding(true, 40));
        CrawlStatusService.SeedingOf(new CrawlJob { SeedFromSitemap = true }).Should().Be(new SitemapSeeding(false, 0));
        CrawlStatusService.SeedingOf(new CrawlJob()).Should().BeNull();
    }
}
