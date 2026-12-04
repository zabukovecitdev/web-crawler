using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Tests.Fakes;

public sealed class FakeSitemapStore : ISitemapStore
{
    public List<SitemapWalkResult> Results { get; } = [];
    public Queue<string> Claims { get; } = new();
    public int EnqueueFinishedCalls { get; private set; }
    public int Reservations { get; private set; }
    public TimeSpan Wait { get; set; } = TimeSpan.Zero;
    public bool Failing { get; set; }
    public List<(string Host, IReadOnlyList<SitemapFileContent> Files)> Completed { get; } = [];

    public Task EnqueueFinishedHosts(TimeSpan refreshAfter, CancellationToken ct)
    {
        EnqueueFinishedCalls++;
        return Task.CompletedTask;
    }

    public List<TimeSpan> Requested { get; } = [];
    public List<SitemapClaim> Released { get; } = [];

    public Task RequestWaitingHosts(TimeSpan maxAge, CancellationToken ct)
    {
        Requested.Add(maxAge);
        return Task.CompletedTask;
    }

    public Task Release(SitemapClaim claim, CancellationToken ct)
    {
        Released.Add(claim);
        return Task.CompletedTask;
    }

    public List<(SitemapClaim Claim, TimeSpan Delay)> RetriedLater { get; } = [];

    public Task RetryLater(SitemapClaim claim, TimeSpan delay, CancellationToken ct)
    {
        RetriedLater.Add((claim, delay));
        return Task.CompletedTask;
    }

    public Task Enqueue(string host, CancellationToken ct) => Task.CompletedTask;

    public Task<SitemapClaim?> ClaimNext(TimeSpan lease, CancellationToken ct) =>
        Task.FromResult(Claims.TryDequeue(out var host) ? new SitemapClaim(host, TestData.Now, TestData.Now + lease) : null);

    public Task<TimeSpan> ReserveFetchSlot(string host, CancellationToken ct)
    {
        Reservations++;
        return Task.FromResult(Wait);
    }

    public Task<bool> Complete(SitemapClaim claim, SitemapWalkResult result, CancellationToken ct)
    {
        if (Failing)
        {
            throw new InvalidOperationException("The store failed.");
        }

        Completed.Add((claim.Host, result.Files));
        Results.Add(result);
        return Task.FromResult(true);
    }
}
