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
    private const string Www = "www.a.example";
    private const string BothHosts = """["a.example","www.a.example"]""";

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private static List<SitemapEntry> Entries(int count, string host = Host) =>
        Enumerable.Range(0, count).Select(i => new SitemapEntry($"https://{host}/p{i}", $"https://{host}/p{i}", null)).ToList();

    private async Task Walked(List<SitemapEntry> entries, string host = Host)
    {
        var store = new PostgresSitemapStore(postgres.DataSource, _time);
        await store.Enqueue(host, default);
        var claim = (await store.ClaimNext(SitemapBatchHandler.Lease, default))!;
        var file = new SitemapFile(host, $"https://{host}/s.xml", null, SitemapKind.UrlSet, entries.Count, TestData.Now);
        await store.Complete(claim, new SitemapWalkResult([new SitemapFileContent(file, entries)], false), default);
    }

    private Task<int> SiteJob(int? maxUrls = null, string hosts = """["a.example"]""") => PostgresTestData.Scalar<int>(
        postgres.DataSource,
        """
        INSERT INTO "CrawlJobs" ("Status", "AllowedHosts", "SeedUrls", "Mode", "Settings")
        VALUES ('Running', @hosts, '[]', 'site', jsonb_build_object('seedFromSitemap', true, 'maxUrls', @maxUrls::int)) RETURNING "Id"
        """,
        new { maxUrls, hosts });

    private Task<IReadOnlyList<SiteSeeded>> SeedReady(PostgresSiteSeedStore? seeds = null) =>
        (seeds ?? new PostgresSiteSeedStore(postgres.DataSource, _time)).SeedReady(SitemapBatchHandler.MaxAttempts, default);

    private Task<int> Discovered(int jobId) => PostgresTestData.Scalar<int>(
        postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId""", new { jobId });

    private async Task<CrawlJob> Reloaded(int jobId) =>
        (await new PostgresCrawlJobRepository(postgres.DataSource).Find(jobId, default))!;

    private PostgresSiteSeedStore SeedsHookedBy(Action onRead) => new(postgres.DataSource, new HookedTimeProvider(TestData.Now, onRead));

    private bool IsStarted(int jobId)
    {
        using var connection = postgres.DataSource.OpenConnection();
        return connection.ExecuteScalar<bool>("""SELECT EXISTS (SELECT 1 FROM "JobSeedHosts" WHERE "JobId" = @jobId)""", new { jobId });
    }

    private void Run(string sql, object parameters)
    {
        using var connection = postgres.DataSource.OpenConnection();
        using var transaction = connection.BeginTransaction();
        connection.Execute("SET LOCAL lock_timeout = '1s'", transaction: transaction);
        connection.Execute(sql, parameters, transaction);
        transaction.Commit();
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

    [Theory]
    [InlineData(null)]
    [InlineData(5000)]
    public async Task SeedReadyOfExactlyOneFullChunkOfRowsSeedsAllOfThemAndMarksTheJob(int? maxUrls)
    {
        await Walked(Entries(5000));
        var jobId = await SiteJob(maxUrls);

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 5000));
        (await Reloaded(jobId)).SitemapSeededAt.Should().NotBeNull();
    }

    [Fact]
    public async Task SeedReadyCountsTheSeedUrlAgainstTheCapAndMarksTheJobWhenTheCapEqualsWhatRemains()
    {
        await Walked(Entries(5));
        var jobId = await SiteJob(maxUrls: 3);
        await PostgresTestData.InsertUrl(postgres.DataSource, jobId, $"https://{Host}/seed");

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 2));
        (await Discovered(jobId)).Should().Be(3);
        (await Reloaded(jobId)).SitemapSeededAt.Should().NotBeNull();
    }

    [Fact]
    public async Task ASiteJobWithTwoHostsFillsTheCapOnceAndMarksBothHostsSeeded()
    {
        await Walked(Entries(4));
        await Walked(Entries(4, Www), Www);
        var jobId = await SiteJob(maxUrls: 3, hosts: BothHosts);

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 3));
        (await Discovered(jobId)).Should().Be(3);
    }

    [Fact]
    public async Task SeedReadyLeavesTheJobRowFreeBetweenTheChunks()
    {
        await Walked(Entries(12_000));
        var jobId = await SiteJob();
        var touches = 0;
        var seeds = SeedsHookedBy(() =>
        {
            if (!IsStarted(jobId))
            {
                return;
            }

            touches++;
            Run("""UPDATE "CrawlJobs" SET "UpdatedAt" = @now WHERE "Id" = @jobId""", new { now = TestData.Now, jobId });
        });

        await SeedReady(seeds);

        touches.Should().Be(3);
        (await Discovered(jobId)).Should().Be(12_000);
    }

    [Fact]
    public async Task ASeedingThatStoppedMidwayResumesAfterItsCursorAndLeavesTheRowsBelowItOut()
    {
        await Walked(Entries(5));
        var jobId = await SiteJob();
        var cursor = await PostgresTestData.Scalar<long>(
            postgres.DataSource, """SELECT "Id" FROM "SitemapUrls" WHERE "Host" = @Host ORDER BY "Id" OFFSET 2 LIMIT 1""", new { Host });
        await PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """INSERT INTO "JobSeedHosts" ("JobId", "Host", "Cursor", "Inserted") VALUES (@jobId, @Host, @cursor, 3) RETURNING 1""",
            new { jobId, Host, cursor });

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 5));
        (await Discovered(jobId)).Should().Be(2);
        var below = await PostgresTestData.Scalar<int>(
            postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId AND "Url" IN ('https://a.example/p0', 'https://a.example/p1', 'https://a.example/p2')""", new { jobId });
        below.Should().Be(0);
    }

    [Fact]
    public async Task ASeedingThatFindsItsJobPausedMidwayKeepsNothingOfTheChunkAndResumesAtOnceWhenTheJobRuns()
    {
        await Walked(Entries(3));
        var jobId = await SiteJob();
        var paused = false;
        var seeds = SeedsHookedBy(() =>
        {
            if (paused || !IsStarted(jobId))
            {
                return;
            }

            paused = true;
            Run("""UPDATE "CrawlJobs" SET "Status" = 'Paused' WHERE "Id" = @jobId""", new { jobId });
        });

        (await SeedReady(seeds)).Should().BeEmpty();
        (await Discovered(jobId)).Should().Be(0);
        (await Reloaded(jobId)).SitemapSeededAt.Should().BeNull();
        Run("""UPDATE "CrawlJobs" SET "Status" = 'Running' WHERE "Id" = @jobId""", new { jobId });

        (await SeedReady()).Should().Equal(new SiteSeeded(jobId, 3));
    }

    [Fact]
    public async Task AChunkOfAWorkerWhoseCursorWasMovedByAnotherRollsBack()
    {
        await Walked(Entries(3));
        var jobId = await SiteJob();
        var moved = false;
        var seeds = SeedsHookedBy(() =>
        {
            if (moved || !IsStarted(jobId))
            {
                return;
            }

            moved = true;
            Run("""UPDATE "JobSeedHosts" SET "Cursor" = 1 WHERE "JobId" = @jobId""", new { jobId });
        });

        (await SeedReady(seeds)).Should().BeEmpty();

        (await Discovered(jobId)).Should().Be(0);
        (await Reloaded(jobId)).SitemapSeededAt.Should().BeNull();
    }

    [Fact]
    public async Task AHostAddedAfterTheReadyCheckKeepsTheJobUnseededUntilItsOwnSitemapsAreSeeded()
    {
        await Walked(Entries(3));
        var jobId = await SiteJob();
        var added = false;
        var seeds = SeedsHookedBy(() =>
        {
            if (added || !IsStarted(jobId))
            {
                return;
            }

            added = true;
            Run("""UPDATE "CrawlJobs" SET "AllowedHosts" = @hosts WHERE "Id" = @jobId""", new { jobId, hosts = BothHosts });
        });

        (await SeedReady(seeds)).Should().BeEmpty();
        (await Reloaded(jobId)).SitemapSeededAt.Should().BeNull();
        (await SeedReady()).Should().BeEmpty();
        await Walked(Entries(2, Www), Www);

        (await SeedReady()).Should().Equal(new SiteSeeded(jobId, 5));
        (await Discovered(jobId)).Should().Be(5);
        (await Reloaded(jobId)).SitemapUrlCount.Should().Be(5);
    }

    [Fact]
    public async Task AHostWhoseRowsHaveLowIdsNextToThoseOfAnotherHostIsSeededCompletely()
    {
        await Walked(Entries(100, Www), Www);
        await Walked(Entries(6000));
        var jobId = await SiteJob(hosts: BothHosts);

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 6100));
        (await Discovered(jobId)).Should().Be(6100);
    }

    [Fact]
    public async Task TwoRunsAtTheSameTimeSeedTheJobOnceAndPublishOneEvent()
    {
        await Walked(Entries(12_000));
        var jobId = await SiteJob();
        var events = new FakeEventPublisher();
        var first = new SiteSeeder(new PostgresSitemapStore(postgres.DataSource, _time), new PostgresSiteSeedStore(postgres.DataSource, _time), events);
        var second = new SiteSeeder(new PostgresSitemapStore(postgres.DataSource, _time), new PostgresSiteSeedStore(postgres.DataSource, _time), events);

        await Task.WhenAll(first.Reconcile(default), second.Reconcile(default));

        events.Published.Should().ContainSingle(e => e.JobId == jobId && e.EventType == CrawlEventTypes.SitemapSeeded);
        (await Discovered(jobId)).Should().Be(12_000);
        (await Reloaded(jobId)).SitemapUrlCount.Should().Be(12_000);
    }

    [Fact]
    public async Task ParsingAndSeedingTheSameUrlsAtOnceNeitherDeadlockNorExceedTheCap()
    {
        await Walked(Entries(2000));
        var jobId = await SiteJob(maxUrls: 300);
        var frontier = new PostgresUrlFrontier(postgres.DataSource, _time);
        var adds = Enumerable.Range(0, 12).Select(round => frontier.AddSeeds(jobId, Reversed(jobId, round), default));

        await Task.WhenAll(adds.Append(SeedReady()));

        (await Discovered(jobId)).Should().Be(300);
    }

    private static List<NewUrl> Reversed(int jobId, int round) =>
        Enumerable.Range(0, 100).Reverse().Select(i => $"https://{Host}/p{round * 150 + i}").Select(url => new NewUrl(jobId, url, url, Host, 0)).ToList();

    private sealed class HookedTimeProvider(DateTimeOffset start, Action onRead) : FakeTimeProvider(start)
    {
        public override DateTimeOffset GetUtcNow()
        {
            onRead();
            return base.GetUtcNow();
        }
    }
}
