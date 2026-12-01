using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SitemapBatchHandler(ISitemapStore store, SitemapRefresher refresher, SiteSeeder siteSeeder, SitemapEnqueueSchedule schedule) : IWorkHandler
{
    public const int MaxAttempts = 5;

    public static readonly TimeSpan RefreshAfter = TimeSpan.FromDays(7);

    public static readonly TimeSpan Lease = TimeSpan.FromHours(2);

    public async Task<int> HandleBatch(CancellationToken ct)
    {
        if (schedule.TryStart())
        {
            await store.EnqueueFinishedHosts(RefreshAfter, ct);
        }

        var claim = await store.ClaimNext(Lease, ct);
        var handled = claim is null ? 0 : await Refresh(claim, ct);
        await siteSeeder.SeedReady(ct);
        return handled;
    }

    private async Task<int> Refresh(SitemapClaim claim, CancellationToken ct)
    {
        await refresher.Refresh(claim, ct);
        return 1;
    }
}
