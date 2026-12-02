using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SiteSeeder(ISitemapStore sitemaps, ISiteSeedStore seeds, ICrawlEventPublisher events)
{
    public static readonly TimeSpan FreshFor = TimeSpan.FromHours(24);

    public async Task Begin(CrawlJob job, CancellationToken ct)
    {
        if (!job.Settings.SeedFromSitemap || job.SitemapSeededAt is not null)
        {
            return;
        }

        foreach (var host in job.AllowedHosts)
        {
            await sitemaps.RequestRefresh(host, FreshFor, ct);
        }
    }

    public async Task SeedReady(CancellationToken ct)
    {
        foreach (var site in await seeds.SeedReady(SitemapBatchHandler.MaxAttempts, ct))
        {
            await events.Publish(site.CrawlJobId, CrawlEventTypes.SitemapSeeded, new { urls = site.Urls }, ct);
        }
    }
}
