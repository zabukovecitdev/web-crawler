using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface IUrlFrontier
{
    Task<IReadOnlyList<ClaimedUrl>> Claim(int batchSize, TimeSpan lease, TimeSpan hold, CancellationToken ct);

    Task Complete(ClaimedUrl url, UrlUpdate update, CrawledPage? page, CancellationToken ct);
}
