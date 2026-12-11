using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface ICrawlResults
{
    Task<CrawlProgress> Progress(int jobId, CancellationToken ct);

    Task<IReadOnlyList<StoredPage>> Pages(int jobId, long afterId, int limit, CancellationToken ct);

    Task<StoredPage?> Page(int jobId, string normalizedUrl, CancellationToken ct);
}
