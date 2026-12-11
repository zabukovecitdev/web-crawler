using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface ICrawlJobRepository
{
    Task<CrawlJob?> FindByToken(Guid token, CancellationToken ct);

    Task<CrawlJob?> FindByKey(string idempotencyKey, CancellationToken ct);

    Task<IReadOnlyList<CrawlJob>> List(string owner, long beforeId, int limit, CancellationToken ct);

    Task<CrawlJob> InsertOrGet(CrawlJob job, CancellationToken ct);

    Task Retire(int jobId, CancellationToken ct);

    Task<int> CountActive(string owner, CancellationToken ct);

    Task<bool> Cancel(CrawlJob job, CancellationToken ct);

    Task<int> FinishJobs(DateTimeOffset now, CancellationToken ct);

    Task<int> DeleteExpired(DateTimeOffset now, int batchSize, CancellationToken ct);
}
