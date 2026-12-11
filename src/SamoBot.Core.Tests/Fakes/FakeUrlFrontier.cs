using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeUrlFrontier(params ClaimedUrl[] due) : IUrlFrontier
{
    public List<(ClaimedUrl Url, UrlUpdate Update, CrawledPage? Page)> Completed { get; } = [];
    public (int BatchSize, TimeSpan Lease, TimeSpan Hold)? LastClaim { get; private set; }

    public Task<IReadOnlyList<ClaimedUrl>> Claim(int batchSize, TimeSpan lease, TimeSpan hold, CancellationToken ct)
    {
        LastClaim = (batchSize, lease, hold);
        return Task.FromResult<IReadOnlyList<ClaimedUrl>>(due);
    }

    public Task Complete(ClaimedUrl url, UrlUpdate update, CrawledPage? page, CancellationToken ct)
    {
        Completed.Add((url, update, page));
        return Task.CompletedTask;
    }
}
