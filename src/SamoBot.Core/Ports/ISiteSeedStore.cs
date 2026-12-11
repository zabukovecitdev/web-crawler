using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface ISiteSeedStore
{
    Task<CrawlJob?> ClaimSeeding(TimeSpan lease, CancellationToken ct);

    Task<TimeSpan> ReserveFetchSlot(string host, CancellationToken ct);

    Task<bool> FinishSeeding(CrawlJob job, IReadOnlyList<NewUrl> urls, CancellationToken ct);
}
