using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresSiteSeedTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const string Host = "a.example";

    private static readonly TimeSpan Lease = SitemapBatchHandler.Lease;

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public async Task InitializeAsync()
    {
        await postgres.Reset();
        await PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """WITH a AS (DELETE FROM "SitemapUrls"), b AS (DELETE FROM "SitemapFiles"), c AS (DELETE FROM "SitemapRequests") SELECT 1""");
    }

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresSitemapStore Store => new(postgres.DataSource, _time);

    private PostgresSiteSeedStore Seeds => new(postgres.DataSource, _time);

    private static SitemapWalkResult Urls(int count, string host = Host)
    {
        var entries = Enumerable.Range(0, count).Select(i => new SitemapEntry($"https://{host}/p{i}", $"https://{host}/p{i}", null)).ToList();
        var file = new SitemapFile(host, $"https://{host}/s.xml", null, SitemapKind.UrlSet, count, TestData.Now);
        return new SitemapWalkResult([new SitemapFileContent(file, entries)], false);
    }

    private async Task Walked(int count, string host = Host)
    {
        await Store.Enqueue(host, default);
        var claim = (await Store.ClaimNext(Lease, default))!;
        await Store.Complete(claim, Urls(count, host), default);
    }

    private Task<int> SiteJob(string allowedHosts = """["a.example"]""") =>
        PostgresTestData.InsertModeJob(postgres.DataSource, "site", allowedHosts, new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant });

    private Task<IReadOnlyList<SiteSeeded>> SeedReady() => Seeds.SeedReady(SitemapBatchHandler.MaxAttempts, default);

    private Task<int> Discovered(int jobId) => PostgresTestData.Scalar<int>(
        postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId AND "Depth" = 0""", new { jobId });

    private Task<IReadOnlyList<int>> Finished() => new PostgresCrawlJobRepository(postgres.DataSource).CompleteFinishedJobs(TestData.Now, default);

    private async Task<CrawlJob> Reloaded(int jobId) =>
        (await new PostgresCrawlJobRepository(postgres.DataSource).Find(jobId, default))!;

    [Fact]
    public async Task SeedReadyInsertsTheSitemapUrlsAsDepthZeroAndMarksTheJobSeeded()
    {
        await Walked(3);
        var jobId = await SiteJob();

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 3));
        (await Discovered(jobId)).Should().Be(3);
        var job = await Reloaded(jobId);
        (job.SitemapSeededAt, job.SitemapUrlCount).Should().Be((TestData.Now, 3));
    }

    [Fact]
    public async Task SeedReadyInsertsEverythingInChunks()
    {
        await Walked(5001);
        var jobId = await SiteJob();

        await SeedReady();

        (await Discovered(jobId)).Should().Be(5001);
    }

    [Fact]
    public async Task SeedReadyKeepsToTheUrlCapOfTheJobAndCountsWhatItInserted()
    {
        await Walked(5);
        var jobId = await SiteJob();
        await PostgresTestData.Scalar<int>(postgres.DataSource, """UPDATE "CrawlJobs" SET "Settings" = jsonb_set("Settings", '{maxUrls}', '2') WHERE "Id" = @jobId RETURNING 1""", new { jobId });

        await SeedReady();

        (await Discovered(jobId)).Should().Be(2);
        (await Reloaded(jobId)).SitemapUrlCount.Should().Be(2);
    }

    [Fact]
    public async Task SeedReadyOfAHostWhoseWalkFoundNothingSeedsZeroUrls()
    {
        await Store.Enqueue(Host, default);
        await Store.Complete((await Store.ClaimNext(Lease, default))!, new SitemapWalkResult([], false), default);
        var jobId = await SiteJob();

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 0));
        (await Reloaded(jobId)).SitemapSeededAt.Should().NotBeNull();
    }

    [Fact]
    public async Task SeedReadySeedsEveryRunningSiteJobOnceAndNeverASpiderJob()
    {
        await Walked(2);
        var first = await SiteJob();
        var second = await SiteJob();
        var spider = await PostgresTestData.InsertModeJob(postgres.DataSource, "spider");

        var seeded = await SeedReady();
        var again = await SeedReady();

        seeded.Select(s => s.CrawlJobId).Should().Equal(first, second);
        again.Should().BeEmpty();
        (await Discovered(spider)).Should().Be(0);
    }

    [Fact]
    public async Task SeedReadyReadsTheSeedSettingAndNotTheModeName()
    {
        await Walked(2);
        var named = await PostgresTestData.InsertModeJob(postgres.DataSource, "site");
        var other = await PostgresTestData.InsertModeJob(postgres.DataSource, "docs", settings: new CrawlSettings { SeedFromSitemap = true });

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(other, 2));
        (await Discovered(named)).Should().Be(0);
    }

    [Fact]
    public async Task AJobThatDoesNotSeedFromTheSitemapCompletesWithoutBeingSeeded()
    {
        var jobId = await PostgresTestData.InsertModeJob(postgres.DataSource, "site");

        (await Finished()).Should().Equal(jobId);
    }

    [Fact]
    public async Task ASiteJobWhoseHostFinishedBeforeTheJobExistedIsSeededByTheNextRun()
    {
        await Walked(2);
        var jobId = await SiteJob();

        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 2));
    }

    [Fact]
    public async Task ASiteJobDoesNotCompleteBeforeItIsSeeded()
    {
        var jobId = await SiteJob();

        (await Finished()).Should().BeEmpty();
        await Walked(0);
        await SeedReady();

        (await Finished()).Should().Equal(jobId);
    }

    [Fact]
    public async Task AJobDoesNotCompleteWhileAHostAddedAfterItWasSeededIsNotSeeded()
    {
        await Walked(0);
        var jobId = await SiteJob();
        await SeedReady();
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "CrawlJobs" SET "AllowedHosts" = '["a.example","www.a.example"]' WHERE "Id" = @jobId RETURNING 1""", new { jobId });

        (await Finished()).Should().BeEmpty();
        await Walked(0, "www.a.example");
        await SeedReady();

        (await Finished()).Should().Equal(jobId);
    }

    [Fact]
    public async Task SeedReadyWaitsForAHostThatHasNoRequestOrAWalkInProgress()
    {
        await SiteJob();

        (await SeedReady()).Should().BeEmpty();
        await Store.Enqueue(Host, default);
        await Store.ClaimNext(Lease, default);

        (await SeedReady()).Should().BeEmpty();
    }

    [Fact]
    public async Task SeedReadySeedsZeroForAHostWhoseWalkGaveUp()
    {
        var jobId = await SiteJob();
        await Store.Enqueue(Host, default);
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "SitemapRequests" SET "Attempts" = @attempts RETURNING 1""", new { attempts = SitemapBatchHandler.MaxAttempts - 1 });

        (await SeedReady()).Should().BeEmpty();
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "SitemapRequests" SET "Attempts" = @attempts RETURNING 1""", new { attempts = SitemapBatchHandler.MaxAttempts });
        var seeded = await SeedReady();

        seeded.Should().Equal(new SiteSeeded(jobId, 0));
    }

    [Fact]
    public async Task AWorkerThatLostItsLeaseSeedsNothingAndTheOwnerOfTheLeaseDoes()
    {
        var jobId = await SiteJob();
        await Store.Enqueue(Host, default);
        var stale = (await Store.ClaimNext(Lease, default))!;
        _time.Advance(Lease + TimeSpan.FromMinutes(1));
        var owner = (await Store.ClaimNext(Lease, default))!;

        (await Store.Complete(stale, Urls(3), default)).Should().BeFalse();
        (await SeedReady()).Should().BeEmpty();
        (await Store.Complete(owner, Urls(3), default)).Should().BeTrue();

        (await SeedReady()).Should().Equal(new SiteSeeded(jobId, 3));
    }

    [Fact]
    public async Task ASiteJobWithTwoAllowedHostsIsSeededOnlyWhenBothWereWalkedAndGetsTheUrlsOfBoth()
    {
        var jobId = await SiteJob("""["a.example","www.a.example"]""");
        await Walked(2);

        (await SeedReady()).Should().BeEmpty();
        await Walked(3, "www.a.example");

        (await SeedReady()).Should().Equal(new SiteSeeded(jobId, 5));
        (await Discovered(jobId)).Should().Be(5);
    }

    private Task RequestWaiting() => Store.RequestWaitingHosts(SiteSeeder.FreshFor, default);

    private async Task<List<string>> Claimed()
    {
        var hosts = new List<string>();
        while (await Store.ClaimNext(Lease, default) is { } claim)
        {
            hosts.Add(claim.Host);
        }

        return hosts;
    }

    [Fact]
    public async Task RequestWaitingHostsQueuesEveryAllowedHostOfARunningUnseededSiteJob()
    {
        await SiteJob("""["a.example","www.a.example"]""");

        await RequestWaiting();

        (await Claimed()).Should().BeEquivalentTo("a.example", "www.a.example");
    }

    [Fact]
    public async Task RequestWaitingHostsReadsSitemapsReadWithinTheLastDayAsFreshAndQueuesNothing()
    {
        await Walked(1);
        await SiteJob();
        _time.Advance(TimeSpan.FromHours(23));

        await RequestWaiting();

        (await Claimed()).Should().BeEmpty();
    }

    [Fact]
    public async Task RequestWaitingHostsQueuesSitemapsReadMoreThanADayAgo()
    {
        await Walked(1);
        await SiteJob();
        _time.Advance(TimeSpan.FromHours(25));

        await RequestWaiting();

        (await Claimed()).Should().Equal(Host);
    }

    [Fact]
    public async Task RequestWaitingHostsDuringARunningWalkDoesNotStartASecondOne()
    {
        await SiteJob();
        await Store.Enqueue(Host, default);
        var claim = (await Store.ClaimNext(Lease, default))!;
        _time.Advance(TimeSpan.FromMinutes(1));

        await RequestWaiting();

        (await Store.Complete(claim, Urls(1), default)).Should().BeTrue();
        (await Claimed()).Should().BeEmpty();
    }

    [Fact]
    public async Task RequestWaitingHostsLeavesAHostWhoseWalkGaveUpAloneInsteadOfRetryingItEveryRun()
    {
        await SiteJob();
        await Store.Enqueue(Host, default);
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "SitemapRequests" SET "Attempts" = @attempts RETURNING 1""", new { attempts = SitemapBatchHandler.MaxAttempts });

        await RequestWaiting();

        var attempts = await PostgresTestData.Scalar<int>(postgres.DataSource, """SELECT "Attempts" FROM "SitemapRequests" WHERE "Host" = 'a.example'""");
        attempts.Should().Be(SitemapBatchHandler.MaxAttempts);
    }

    [Fact]
    public async Task RequestWaitingHostsIgnoresSpiderJobsPausedJobsAndHostsThatAreSeededAlready()
    {
        await PostgresTestData.InsertModeJob(postgres.DataSource, "spider", """["b.example"]""");
        await PostgresTestData.InsertModeJob(
            postgres.DataSource, "site", """["c.example"]""", new CrawlSettings { SeedFromSitemap = true }, "Paused");
        var seeded = await SiteJob("""["d.example"]""");
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """INSERT INTO "JobSeedHosts" ("JobId", "Host", "SeededAt") VALUES (@seeded, 'd.example', @now) RETURNING 1""", new { seeded, now = TestData.Now });

        await RequestWaiting();

        (await Claimed()).Should().BeEmpty();
    }

    [Fact]
    public async Task TheReconcilerRequestsAHostThatNobodyRequestedAndSeedsTheJobOnceTheWalkIsDone()
    {
        var jobId = await SiteJob();
        var events = new FakeEventPublisher();
        var seeder = new SiteSeeder(Store, Seeds, events);

        (await seeder.Reconcile(default)).Should().Be(0);
        await Store.Complete((await Store.ClaimNext(Lease, default))!, Urls(2), default);
        (await seeder.Reconcile(default)).Should().Be(1);

        (await Discovered(jobId)).Should().Be(2);
        events.Published.Should().ContainSingle(e => e.JobId == jobId && e.EventType == CrawlEventTypes.SitemapSeeded);
    }

    [Fact]
    public async Task ASeededJobIsNotSeededOrRequestedAgainByTheNextRuns()
    {
        await Walked(2);
        await SiteJob();
        var seeder = new SiteSeeder(Store, Seeds, new FakeEventPublisher());

        await seeder.Reconcile(default);
        _time.Advance(TimeSpan.FromDays(2));

        (await seeder.Reconcile(default)).Should().Be(0);
        (await Claimed()).Should().BeEmpty();
    }
}
