using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SitemapBatchHandler(ISitemapStore store, SitemapRefresher refresher, SitemapEnqueueSchedule schedule) : IWorkHandler
{
    public const int MaxAttempts = 5;

    public static readonly TimeSpan RefreshAfter = TimeSpan.FromDays(7);

    public static readonly TimeSpan Lease = TimeSpan.FromHours(2);

    public static readonly TimeSpan RetryAfterFailure = TimeSpan.FromMinutes(1);

    public async Task<int> HandleBatch(CancellationToken ct)
    {
        if (schedule.TryStart())
        {
            await store.EnqueueFinishedHosts(RefreshAfter, ct);
        }

        var claim = await store.ClaimNext(Lease, ct);
        return claim is null ? 0 : await Refresh(claim, ct);
    }

    private async Task<int> Refresh(SitemapClaim claim, CancellationToken ct)
    {
        try
        {
            await refresher.Refresh(claim, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await store.Release(claim, CancellationToken.None);
            throw;
        }
        catch (Exception)
        {
            await store.RetryLater(claim, RetryAfterFailure, CancellationToken.None);
            throw;
        }

        return 1;
    }
}
