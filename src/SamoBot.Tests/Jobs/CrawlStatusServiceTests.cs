using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Tests.Jobs;

public class CrawlStatusServiceTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static CrawlJob Job(CrawlMode mode, CrawlJobStatus status)
    {
        var job = new CrawlJob { Id = 1, Mode = mode };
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

    private static CrawlStatus Describe(CrawlMode mode, CrawlJobStatus status, JobLinkFacts? link = null, SitemapSeeding? sitemap = null) =>
        CrawlStatusService.Describe(Job(mode, status), link, sitemap);

    [Theory]
    [InlineData(CrawlJobStatus.Pending, "queued", false)]
    [InlineData(CrawlJobStatus.Running, "running", false)]
    [InlineData(CrawlJobStatus.Paused, "running", false)]
    [InlineData(CrawlJobStatus.Completed, "completed", true)]
    [InlineData(CrawlJobStatus.Cancelled, "cancelled", true)]
    public void ASpiderJobMapsItsStatusToAWordAndDone(CrawlJobStatus status, string word, bool done)
    {
        var result = Describe(CrawlMode.Spider, status);

        (result.Word, result.Done, result.Error).Should().Be((word, done, (string?)null));
    }

    [Fact]
    public void ASiteJobIsDiscoveringWhileItsSitemapsAreNotSeeded()
    {
        var result = Describe(CrawlMode.Site, CrawlJobStatus.Running, sitemap: new SitemapSeeding(false, 0));

        (result.Word, result.Done).Should().Be(("discovering", false));
    }

    [Fact]
    public void ASiteJobIsRunningOnceItsSitemapsAreSeeded()
    {
        var result = Describe(CrawlMode.Site, CrawlJobStatus.Running, sitemap: new SitemapSeeding(true, 12));

        result.Word.Should().Be("running");
        result.Sitemap.Should().Be(new SitemapSeeding(true, 12));
    }

    [Fact]
    public void ASiteJobWithoutSeedingStateIsJustRunning() =>
        Describe(CrawlMode.Site, CrawlJobStatus.Running).Word.Should().Be("running");

    [Fact]
    public void ASpiderJobIsNeverDiscovering() =>
        Describe(CrawlMode.Spider, CrawlJobStatus.Running, sitemap: new SitemapSeeding(false, 0)).Word.Should().Be("running");

    [Theory]
    [InlineData(LinkState.Indexed)]
    [InlineData(LinkState.NotIndexed)]
    public void ACompletedPageJobWithAStoredPageIsCompleted(LinkState state)
    {
        var result = Describe(CrawlMode.Page, CrawlJobStatus.Completed, Link(state));

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, (string?)null));
    }

    [Theory]
    [InlineData(LinkState.Parsing)]
    [InlineData(LinkState.Indexing)]
    public void ACompletedPageJobWhoseLinkIsStillBeingParsedOrIndexedIsNotDone(LinkState state)
    {
        var result = Describe(CrawlMode.Page, CrawlJobStatus.Completed, Link(state));

        (result.Word, result.Done, result.Error).Should().Be(("running", false, (string?)null));
    }

    [Fact]
    public void ACompletedSiteJobWhoseOnlyLinkRedirectedElsewhereHasAnError()
    {
        var result = Describe(CrawlMode.Site, CrawlJobStatus.Completed, Link(LinkState.Skipped, "redirect", 301));

        (result.Word, result.Done, result.Error).Should().Be(("completed", true, LinkReasons.OffSiteRedirect));
    }

    [Fact]
    public void ACompletedPageJobWithoutALinkHasNoPageToShow()
    {
        var result = Describe(CrawlMode.Page, CrawlJobStatus.Completed);

        (result.Word, result.Done, result.Error).Should().Be(("failed", true, "No page was stored"));
    }

    [Theory]
    [InlineData(LinkState.Skipped, "robots", 0, "robots.txt disallows this page")]
    [InlineData(LinkState.Failed, "http-404", 404, "HTTP 404")]
    [InlineData(LinkState.Failed, null, 404, "HTTP 404")]
    [InlineData(LinkState.Failed, "timeout", 0, "Timed out")]
    [InlineData(LinkState.Skipped, "blocked-address", 0, "The address is private or reserved")]
    public void ACompletedPageJobWhoseLinkStoredNothingFailsWithTheReason(LinkState state, string? reason, int code, string error)
    {
        var result = Describe(CrawlMode.Page, CrawlJobStatus.Completed, Link(state, reason, code));

        (result.Word, result.Done, result.Error).Should().Be(("failed", true, error));
    }

    [Fact]
    public void ACancelledPageJobSaysItWasCancelled() =>
        Describe(CrawlMode.Page, CrawlJobStatus.Cancelled).Error.Should().Be("The crawl was cancelled");

    [Fact]
    public void SeedingOfReportsTheSeedingStateOfASiteJobOnly()
    {
        var seeded = new CrawlJob { Mode = CrawlMode.Site, SitemapSeededAt = Now, SitemapUrlCount = 40 };

        CrawlStatusService.SeedingOf(seeded).Should().Be(new SitemapSeeding(true, 40));
        CrawlStatusService.SeedingOf(new CrawlJob { Mode = CrawlMode.Site }).Should().Be(new SitemapSeeding(false, 0));
        CrawlStatusService.SeedingOf(new CrawlJob { Mode = CrawlMode.Spider }).Should().BeNull();
    }
}
