using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeSiteSeedStore(CrawlJob? claimable = null, TimeSpan? wait = null) : ISiteSeedStore
{
    public List<(CrawlJob Job, IReadOnlyList<NewUrl> Urls)> Finished { get; } = [];
    public List<string> Reserved { get; } = [];
    public TimeSpan? LastLease { get; private set; }

    public Task<CrawlJob?> ClaimSeeding(TimeSpan lease, CancellationToken ct)
    {
        LastLease = lease;
        return Task.FromResult(claimable);
    }

    public Task<TimeSpan> ReserveFetchSlot(string host, CancellationToken ct)
    {
        Reserved.Add(host);
        return Task.FromResult(wait ?? TimeSpan.Zero);
    }

    public Task<bool> FinishSeeding(CrawlJob job, IReadOnlyList<NewUrl> urls, CancellationToken ct)
    {
        Finished.Add((job, urls));
        return Task.FromResult(true);
    }
}
