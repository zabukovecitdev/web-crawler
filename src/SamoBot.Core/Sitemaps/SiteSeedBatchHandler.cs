using SamoBot.Core.Common;

namespace SamoBot.Core.Sitemaps;

public sealed class SiteSeedBatchHandler(SiteSeeder seeder) : IWorkHandler
{
    public Task<int> HandleBatch(CancellationToken ct) => seeder.Reconcile(ct);
}
