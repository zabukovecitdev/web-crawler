using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SiteSeeder(ISitemapStore sitemaps, ISiteSeedStore seeds, ICrawlEventPublisher events)
{
    public static readonly TimeSpan FreshFor = TimeSpan.FromHours(24);

    public async Task<int> Reconcile(CancellationToken ct)
    {
        await sitemaps.RequestWaitingHosts(FreshFor, ct);
        var seeded = await seeds.SeedReady(SitemapBatchHandler.MaxAttempts, ct);
        foreach (var site in seeded)
        {
            await events.Publish(site.CrawlJobId, CrawlEventTypes.SitemapSeeded, new { urls = site.Urls }, ct);
        }

        return seeded.Count;
    }
}
