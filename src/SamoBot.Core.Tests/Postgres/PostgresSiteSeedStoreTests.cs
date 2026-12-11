using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresSiteSeedStoreTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(10);

    private static readonly string[] SitemapUrls = ["https://a.example/1", "https://a.example/2"];

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresSiteSeedStore Store() => new(postgres.DataSource, _time);

    private Task<CrawlJob> Insert(CrawlJob job) => new PostgresCrawlJobRepository(postgres.DataSource).InsertOrGet(job, default);

    [Fact]
    public async Task ClaimSeedingGivesASeedingJobOnceWhileTheLeaseHolds()
    {
        var job = await Insert(TestJobs.Site());

        var first = await Store().ClaimSeeding(Lease, default);
        var whileLeased = await Store().ClaimSeeding(Lease, default);
        _time.Advance(Lease + TimeSpan.FromSeconds(1));
        var afterLease = await Store().ClaimSeeding(Lease, default);

        first!.Token.Should().Be(job.Token);
        whileLeased.Should().BeNull();
        afterLease!.Token.Should().Be(job.Token);
    }

    [Fact]
    public async Task AJobThatFailedToSeedThreeTimesStartsRunningWithItsSeedOnly()
    {
        var job = await Insert(TestJobs.Site());
        for (var attempt = 0; attempt < PostgresSiteSeedStore.MaxAttempts; attempt++)
        {
            (await Store().ClaimSeeding(Lease, default)).Should().NotBeNull();
            _time.Advance(Lease + TimeSpan.FromSeconds(1));
        }

        (await Store().ClaimSeeding(Lease, default)).Should().BeNull();

        var status = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "Status" FROM "CrawlJobs" WHERE "Id" = @id""", new { id = job.Id });
        status.Should().Be("Running");
    }

    [Fact]
    public async Task FinishSeedingAddsTheSitemapUrlsAndStartsTheJob()
    {
        var job = await Insert(TestJobs.Site());
        var claimed = (await Store().ClaimSeeding(Lease, default))!;
        var urls = SitemapUrls
            .Select(url => new NewUrl(job.Id, url, url, "a.example", 1))
            .ToList();

        var started = await Store().FinishSeeding(claimed, urls, default);

        started.Should().BeTrue();
        var row = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "CrawlJobs" WHERE "Id" = @id""", new { id = job.Id });
        ((string)row.Status).Should().Be("Running");
        ((int)row.SitemapUrlCount).Should().Be(2);
        (await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" """)).Should().Be(3);
    }

    [Fact]
    public async Task FinishSeedingOfACancelledJobAddsNothing()
    {
        var job = await Insert(TestJobs.Site());
        var claimed = (await Store().ClaimSeeding(Lease, default))!;
        job.Cancel(TestData.Now);
        await new PostgresCrawlJobRepository(postgres.DataSource).Cancel(job, default);

        var started = await Store().FinishSeeding(claimed, [new NewUrl(job.Id, "https://a.example/1", "https://a.example/1", "a.example", 1)], default);

        started.Should().BeFalse();
        (await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" """)).Should().Be(1);
    }

    [Fact]
    public async Task ReserveFetchSlotSpacesSitemapDownloadsByTheHostDelay()
    {
        var first = await Store().ReserveFetchSlot("new.example", default);
        var second = await Store().ReserveFetchSlot("new.example", default);

        (first, second).Should().Be((TimeSpan.Zero, TimeSpan.FromSeconds(1)));
    }
}
