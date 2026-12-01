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

    private const string CancelledMessage = "The crawl was cancelled.";
    private const string NoPageStored = "No page was stored.";

    public static CrawlStatus Describe(CrawlJob job, JobLinkFacts? pageLink, SitemapSeeding? sitemap)
    {
        var word = IsDiscovering(job, sitemap) ? Discovering : WordOf(job.Status);
        if (IsFailed(job, word, pageLink))
        {
            return new CrawlStatus(Failed, true, pageLink is null ? NoPageStored : LinkReasons.Error(pageLink), sitemap);
        }

        return new CrawlStatus(word, word is Completed or Cancelled, CancelledError(job, word), sitemap);
    }

    public static SitemapSeeding? SeedingOf(CrawlJob job) =>
        job.Mode == CrawlMode.Site ? new SitemapSeeding(job.SitemapSeededAt is not null, job.SitemapUrlCount ?? 0) : null;

    private static string? CancelledError(CrawlJob job, string word) =>
        word == Cancelled && job.Mode == CrawlMode.Page ? CancelledMessage : null;

    public static bool HasStoredPage(JobLinkFacts? link) =>
        link?.State is LinkState.Parsing or LinkState.Indexing or LinkState.Indexed or LinkState.NotIndexed;

    private static bool IsFailed(CrawlJob job, string word, JobLinkFacts? pageLink) =>
        word == Failed || (word == Completed && job.Mode == CrawlMode.Page && !HasStoredPage(pageLink));

    private static bool IsDiscovering(CrawlJob job, SitemapSeeding? sitemap) =>
        job.Status == CrawlJobStatus.Running && job.Mode == CrawlMode.Site && sitemap is { Seeded: false };

    private static string WordOf(CrawlJobStatus status) => status switch
    {
        CrawlJobStatus.Running or CrawlJobStatus.Paused => Running,
        CrawlJobStatus.Completed => Completed,
        CrawlJobStatus.Cancelled => Cancelled,
        CrawlJobStatus.Failed => Failed,
        _ => Queued
    };
}
