using Dapper;
using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresSiteSeedingTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const string Host = "a.example";

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public async Task InitializeAsync()
    {
        await postgres.Reset();
        await PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """WITH a AS (DELETE FROM "SitemapUrls"), b AS (DELETE FROM "SitemapFiles"), c AS (DELETE FROM "SitemapRequests") SELECT 1""");
    }

    public Task DisposeAsync() => Task.CompletedTask;

    private static List<SitemapEntry> Entries(int count) =>
        Enumerable.Range(0, count).Select(i => new SitemapEntry($"https://{Host}/p{i}", $"https://{Host}/p{i}", null)).ToList();

    private async Task Walked(List<SitemapEntry> entries)
    {
        var store = new PostgresSitemapStore(postgres.DataSource, _time);
        await store.Enqueue(Host, default);
        var claim = (await store.ClaimNext(SitemapBatchHandler.Lease, default))!;
        var file = new SitemapFile(Host, $"https://{Host}/s.xml", null, SitemapKind.UrlSet, entries.Count, TestData.Now);
        await store.Complete(claim, new SitemapWalkResult([new SitemapFileContent(file, entries)], false), default);
    }

    private Task<int> SiteJob(int? maxUrls = null) => PostgresTestData.Scalar<int>(
        postgres.DataSource,
        """
        INSERT INTO "CrawlJobs" ("Status", "AllowedHosts", "SeedUrls", "Mode", "Settings")
        VALUES ('Running', '["a.example"]', '[]', 'site', jsonb_build_object('seedFromSitemap', true, 'maxUrls', @maxUrls::int)) RETURNING "Id"
        """,
        new { maxUrls });

    private Task<IReadOnlyList<SiteSeeded>> SeedReady(PostgresSiteSeedStore? seeds = null) =>
        (seeds ?? new PostgresSiteSeedStore(postgres.DataSource, _time)).SeedReady(SitemapBatchHandler.MaxAttempts, default);

    private Task<int> Discovered(int jobId) => PostgresTestData.Scalar<int>(
        postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId""", new { jobId });

    private async Task<CrawlJob> Reloaded(int jobId) =>
        (await new PostgresCrawlJobRepository(postgres.DataSource).Find(jobId, default))!;

    private async Task TouchJob(int jobId)
    {
        await using var connection = await postgres.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await connection.ExecuteAsync("SET LOCAL lock_timeout = '1s'", transaction: transaction);
        await connection.ExecuteAsync("""UPDATE "CrawlJobs" SET "UpdatedAt" = @now WHERE "Id" = @jobId""", new { now = TestData.Now, jobId }, transaction);
        await transaction.CommitAsync();
    }

    [Fact]
    public async Task SeedReadyFillsTheUrlCapWithInsertedRowsWhenTheSitemapRepeatsAUrlAfterNormalisation()
    {
        var entries = Entries(5100);
        entries[1] = new SitemapEntry($"https://{Host}/p0?again", $"https://{Host}/p0", null);
        await Walked(entries);
        var jobId = await SiteJob(maxUrls: 5000);

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 5000));
        (await Discovered(jobId)).Should().Be(5000);
    }

    [Fact]
    public async Task SeedReadyCountsOnlyTheUrlsItInsertedWhenSomeWereStoredAlready()
    {
        await Walked(Entries(4));
        var jobId = await SiteJob();
        await PostgresTestData.InsertUrl(postgres.DataSource, jobId, $"https://{Host}/p1");

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 3));
        (await Discovered(jobId)).Should().Be(4);
    }

    [Fact]
    public async Task SeedReadyLeavesTheJobRowFreeWhileItInsertsChunks()
    {
        await Walked(Entries(30_000));
        var jobId = await SiteJob();

        var seeding = Task.Run(() => SeedReady());
        var touches = 0;
        while (!seeding.IsCompleted)
        {
            await TouchJob(jobId);
            touches++;
        }

        await seeding;
        touches.Should().BeGreaterThan(0);
        (await Discovered(jobId)).Should().Be(30_000);
    }

    [Fact]
    public async Task ASeedingThatDiedMidwayIsLeftAloneUntilItsLeaseExpiresThenResumedWithoutDuplicates()
    {
        await Walked(Entries(5));
        var jobId = await SiteJob();
        for (var i = 0; i < 3; i++)
        {
            await PostgresTestData.InsertUrl(postgres.DataSource, jobId, $"https://{Host}/p{i}");
        }

        var cursor = await PostgresTestData.Scalar<long>(
            postgres.DataSource, """SELECT "Id" FROM "SitemapUrls" WHERE "Host" = @Host ORDER BY "Id" OFFSET 2 LIMIT 1""", new { Host });
        await PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """UPDATE "CrawlJobs" SET "SitemapSeedLeaseUntil" = @lease, "SitemapSeedCursor" = @cursor, "SitemapUrlCount" = 3 WHERE "Id" = @jobId RETURNING 1""",
            new { lease = TestData.Now.AddMinutes(5), cursor, jobId });

        (await SeedReady()).Should().BeEmpty();
        _time.Advance(TimeSpan.FromMinutes(6));
        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 5));
        (await Discovered(jobId)).Should().Be(5);
        (await Reloaded(jobId)).SitemapSeededAt.Should().NotBeNull();
    }

    [Fact]
    public async Task ASeedingThatFindsItsJobPausedMidwayStopsAndKeepsNothingOfTheChunk()
    {
        await Walked(Entries(3));
        var jobId = await SiteJob();
        var paused = false;
        var time = new HookedTimeProvider(TestData.Now, () =>
        {
            if (!paused && IsClaimed(jobId))
            {
                paused = true;
                Pause(jobId);
            }
        });

        var seeded = await SeedReady(new PostgresSiteSeedStore(postgres.DataSource, time));

        seeded.Should().BeEmpty();
        (await Discovered(jobId)).Should().Be(0);
        (await Reloaded(jobId)).SitemapSeededAt.Should().BeNull();
    }

    private bool IsClaimed(int jobId)
    {
        using var connection = postgres.DataSource.OpenConnection();
        return connection.ExecuteScalar<bool>("""SELECT "SitemapSeedLeaseUntil" IS NOT NULL FROM "CrawlJobs" WHERE "Id" = @jobId""", new { jobId });
    }

    private void Pause(int jobId)
    {
        using var connection = postgres.DataSource.OpenConnection();
        connection.Execute("""UPDATE "CrawlJobs" SET "Status" = 'Paused' WHERE "Id" = @jobId""", new { jobId });
    }

    private sealed class HookedTimeProvider(DateTimeOffset start, Action onRead) : FakeTimeProvider(start)
    {
        public override DateTimeOffset GetUtcNow()
        {
            onRead();
            return base.GetUtcNow();
        }
    }
}
