using SamoBot.Core.Domain;

namespace SamoBot.Core.Jobs;

public sealed record SitemapSeeding(bool Seeded, int Urls);

public sealed record CrawlStatus(string Word, bool Done, string? Error, SitemapSeeding? Sitemap);

public static class CrawlStatusService
{
    public const string Queued = "queued";
    public const string Discovering = "discovering";
    public const string Running = "running";
    public const string Completed = "completed";
    public const string Failed = "failed";
    public const string Cancelled = "cancelled";

    private const string UnrelatedHost = "unrelated.invalid";
    private const string CancelledMessage = "The crawl was cancelled";
    private const string NoPageStored = "No page was stored";

    public static CrawlStatus Describe(CrawlJob job, JobLinkFacts? link, SitemapSeeding? sitemap)
    {
        var word = IsDiscovering(job, sitemap) ? Discovering : WordOf(job.Status);
        if (IsFailed(job, word, link))
        {
            return new CrawlStatus(Failed, true, link is null ? NoPageStored : LinkReasons.Error(link), sitemap);
        }

        if (IsIndexing(job, word, link))
        {
            return new CrawlStatus(Running, false, null, sitemap);
        }

        return new CrawlStatus(word, word is Completed or Cancelled, ErrorOf(job, word, link), sitemap);
    }

    public static SitemapSeeding? SeedingOf(CrawlJob job) =>
        job.Settings.SeedFromSitemap ? new SitemapSeeding(job.SitemapSeededAt is not null, job.SitemapUrlCount ?? 0) : null;

    private static string? ErrorOf(CrawlJob job, string word, JobLinkFacts? link)
    {
        if (word == Cancelled)
        {
            return ShowsPage(job) ? CancelledMessage : null;
        }

        return word == Completed && link is { FailReason: Redirected.Reason } && !job.Settings.RedirectScope.Allows(link.Host, UnrelatedHost)
            ? LinkReasons.OffSiteRedirect
            : null;
    }

    private static bool IsIndexing(CrawlJob job, string word, JobLinkFacts? link) =>
        word == Completed && ShowsPage(job) && link?.State is LinkState.Parsing or LinkState.Indexing;

    public static bool HasStoredPage(JobLinkFacts? link) =>
        link?.State is LinkState.Parsing or LinkState.Indexing or LinkState.Indexed or LinkState.NotIndexed;

    private static bool IsFailed(CrawlJob job, string word, JobLinkFacts? link) =>
        word == Failed || (word == Completed && ShowsPage(job) && !HasStoredPage(link));

    private static bool ShowsPage(CrawlJob job) => job.Settings.Result == ResultKind.Page;

    private static bool IsDiscovering(CrawlJob job, SitemapSeeding? sitemap) =>
        job.Status == CrawlJobStatus.Running && job.Settings.SeedFromSitemap && sitemap is { Seeded: false };

    private static string WordOf(CrawlJobStatus status) => status switch
    {
        CrawlJobStatus.Running or CrawlJobStatus.Paused => Running,
        CrawlJobStatus.Completed => Completed,
        CrawlJobStatus.Cancelled => Cancelled,
        CrawlJobStatus.Failed => Failed,
        _ => Queued
    };
}
