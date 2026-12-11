using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeCrawlJobRepository : ICrawlJobRepository
{
    private readonly List<StoredJob> _jobs = [];
    private int _nextId = 42;

    public List<int> Retired { get; } = [];
    public List<CrawlJob> Cancelled { get; } = [];
    public int FinishResult { get; set; }
    public int DeleteResult { get; set; }
    public (DateTimeOffset Now, int BatchSize)? LastDelete { get; private set; }
    public DateTimeOffset? LastFinish { get; private set; }
    public int ActiveCount { get; set; }
    public Func<CrawlJob, CrawlJob?>? Race { get; set; }

    public IReadOnlyList<CrawlJob> All => _jobs.Select(stored => stored.Job).ToList();

    public CrawlJob Add(CrawlJob job, string? key = null)
    {
        var stored = Clone(job, job.Id == 0 ? _nextId++ : job.Id);
        _jobs.Add(new StoredJob(stored, key ?? job.IdempotencyKey));
        return stored;
    }

    public Task<CrawlJob?> FindByToken(Guid token, CancellationToken ct) =>
        Task.FromResult(_jobs.Select(stored => stored.Job).FirstOrDefault(job => job.Token == token));

    public Task<CrawlJob?> FindByKey(string idempotencyKey, CancellationToken ct) =>
        Task.FromResult(_jobs.FirstOrDefault(stored => stored.Key == idempotencyKey)?.Job);

    public Task<IReadOnlyList<CrawlJob>> List(string owner, long beforeId, int limit, CancellationToken ct)
    {
        IReadOnlyList<CrawlJob> rows = _jobs
            .Select(stored => stored.Job)
            .Where(job => job.Owner == owner && (beforeId == 0 || job.Id < beforeId))
            .OrderByDescending(job => job.Id)
            .Take(limit)
            .ToList();
        return Task.FromResult(rows);
    }

    public Task<CrawlJob> InsertOrGet(CrawlJob job, CancellationToken ct)
    {
        var raced = Race?.Invoke(job);
        return Task.FromResult(raced ?? Add(job));
    }

    public Task Retire(int jobId, CancellationToken ct)
    {
        Retired.Add(jobId);
        var index = _jobs.FindIndex(stored => stored.Job.Id == jobId);
        _jobs[index] = _jobs[index] with { Key = null };
        return Task.CompletedTask;
    }

    public Task<int> CountActive(string owner, CancellationToken ct) => Task.FromResult(ActiveCount);

    public Task<bool> Cancel(CrawlJob job, CancellationToken ct)
    {
        Cancelled.Add(job);
        return Task.FromResult(true);
    }

    public Task<int> FinishJobs(DateTimeOffset now, CancellationToken ct)
    {
        LastFinish = now;
        return Task.FromResult(FinishResult);
    }

    public Task<int> DeleteExpired(DateTimeOffset now, int batchSize, CancellationToken ct)
    {
        LastDelete = (now, batchSize);
        return Task.FromResult(DeleteResult);
    }

    private static CrawlJob Clone(CrawlJob job, int id)
    {
        typeof(CrawlJob).GetProperty(nameof(CrawlJob.Id))!.SetValue(job, id);
        return job;
    }

    private sealed record StoredJob(CrawlJob Job, string? Key);
}
