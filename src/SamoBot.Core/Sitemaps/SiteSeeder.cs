using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SiteSeeder(ISitemapStore sitemaps, ISiteSeedStore seeds, ICrawlEventPublisher events)
{
    public static readonly TimeSpan FreshFor = TimeSpan.FromHours(24);

    public async Task Begin(CrawlJob job, CancellationToken ct)
    {
        var host = job.AllowedHosts.Count > 0 ? job.AllowedHosts[0] : null;
        if (job.Mode != CrawlMode.Site || job.SitemapSeededAt is not null || host is null)
        {
            return;
        }

        if (await sitemaps.RequestRefresh(host, FreshFor, ct))
        {
            await SeedHost(host, ct);
        }
    }

    public async Task SeedHost(string host, CancellationToken ct) =>
        await Announce(await seeds.SeedHost(host, ct), ct);

    public async Task SeedAbandoned(CancellationToken ct) =>
        await Announce(await seeds.SeedAbandoned(SitemapBatchHandler.MaxAttempts, ct), ct);

    private async Task Announce(IReadOnlyList<SiteSeeded> seeded, CancellationToken ct)
    {
        foreach (var site in seeded)
        {
            await events.Publish(site.CrawlJobId, CrawlEventTypes.SitemapSeeded, new { urls = site.Urls }, ct);
        }
    }
}
