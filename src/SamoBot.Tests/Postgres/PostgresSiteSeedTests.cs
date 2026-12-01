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

    private static SitemapWalkResult Urls(int count)
    {
        var entries = Enumerable.Range(0, count).Select(i => new SitemapEntry($"https://a.example/p{i}", $"https://a.example/p{i}", null)).ToList();
        var file = new SitemapFile(Host, "https://a.example/s.xml", null, SitemapKind.UrlSet, count, TestData.Now);
        return new SitemapWalkResult([new SitemapFileContent(file, entries)], false);
    }

    private async Task Walked(int count)
    {
        await Store.Enqueue(Host, default);
        var claim = (await Store.ClaimNext(Lease, default))!;
        await Store.Complete(claim, Urls(count), default);
    }

    private Task<int> SiteJob() => PostgresTestData.InsertModeJob(postgres.DataSource, "Site");

    private Task<int> Discovered(int jobId) => PostgresTestData.Scalar<int>(
        postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId AND "Depth" = 0""", new { jobId });

    private Task<IReadOnlyList<int>> Finished() => new PostgresCrawlJobRepository(postgres.DataSource).CompleteFinishedJobs(TestData.Now, default);

    private async Task<CrawlJob> Reloaded(int jobId) =>
        (await new PostgresCrawlJobRepository(postgres.DataSource).Find(jobId, default))!;

    [Fact]
    public async Task SeedHostInsertsTheSitemapUrlsAsDepthZeroAndMarksTheJobSeeded()
    {
        await Walked(3);
        var jobId = await SiteJob();

        var seeded = await Seeds.SeedHost(Host, default);

        seeded.Should().Equal(new SiteSeeded(jobId, 3));
        (await Discovered(jobId)).Should().Be(3);
        var job = await Reloaded(jobId);
        (job.SitemapSeededAt, job.SitemapUrlCount).Should().Be((TestData.Now, 3));
    }

    [Fact]
    public async Task SeedHostInsertsEverythingInChunks()
    {
        await Walked(5001);
        var jobId = await SiteJob();

        await Seeds.SeedHost(Host, default);

        (await Discovered(jobId)).Should().Be(5001);
    }

    [Fact]
    public async Task SeedHostKeepsToTheUrlCapOfTheJobButCountsWhatTheSitemapHeld()
    {
        await Walked(5);
        var jobId = await SiteJob();
        await PostgresTestData.Scalar<int>(postgres.DataSource, """UPDATE "CrawlJobs" SET "MaxUrls" = 2 WHERE "Id" = @jobId RETURNING 1""", new { jobId });

        await Seeds.SeedHost(Host, default);

        (await Discovered(jobId)).Should().Be(2);
        (await Reloaded(jobId)).SitemapUrlCount.Should().Be(5);
    }

    [Fact]
    public async Task SeedHostOfAHostWithoutASitemapSeedsZeroUrls()
    {
        var jobId = await SiteJob();

        var seeded = await Seeds.SeedHost(Host, default);

        seeded.Should().Equal(new SiteSeeded(jobId, 0));
        (await Reloaded(jobId)).SitemapSeededAt.Should().NotBeNull();
    }

    [Fact]
    public async Task SeedHostSeedsEveryRunningSiteJobOfTheHostOnce()
    {
        await Walked(2);
        var first = await SiteJob();
        var second = await SiteJob();
        var spider = await PostgresTestData.InsertModeJob(postgres.DataSource, "Spider");

        var seeded = await Seeds.SeedHost(Host, default);
        var again = await Seeds.SeedHost(Host, default);

        seeded.Select(s => s.CrawlJobId).Should().Equal(first, second);
        again.Should().BeEmpty();
        (await Discovered(spider)).Should().Be(0);
    }

    [Fact]
    public async Task ASiteJobDoesNotCompleteBeforeItIsSeeded()
    {
        var jobId = await SiteJob();

        (await Finished()).Should().BeEmpty();
        await Seeds.SeedHost(Host, default);

        (await Finished()).Should().Equal(jobId);
    }

    [Fact]
    public async Task SeedAbandonedSeedsZeroForAHostWhoseWalkGaveUp()
    {
        var jobId = await SiteJob();
        await Store.Enqueue(Host, default);
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "SitemapRequests" SET "Attempts" = @attempts RETURNING 1""", new { attempts = SitemapBatchHandler.MaxAttempts - 1 });

        (await Seeds.SeedAbandoned(SitemapBatchHandler.MaxAttempts, default)).Should().BeEmpty();
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "SitemapRequests" SET "Attempts" = @attempts RETURNING 1""", new { attempts = SitemapBatchHandler.MaxAttempts });
        var seeded = await Seeds.SeedAbandoned(SitemapBatchHandler.MaxAttempts, default);

        seeded.Should().Equal(new SiteSeeded(jobId, 0));
    }

    [Fact]
    public async Task RequestRefreshQueuesTheHostAndReportsItAsNotFresh()
    {
        (await Store.RequestRefresh(Host, SiteSeeder.FreshFor, default)).Should().BeFalse();

        (await Store.ClaimNext(Lease, default))!.Host.Should().Be(Host);
    }

    [Fact]
    public async Task RequestRefreshReportsSitemapsReadWithinTheLastDayAsFreshAndQueuesNothing()
    {
        await Walked(1);
        _time.Advance(TimeSpan.FromHours(23));

        (await Store.RequestRefresh(Host, SiteSeeder.FreshFor, default)).Should().BeTrue();

        (await Store.ClaimNext(Lease, default)).Should().BeNull();
    }

    [Fact]
    public async Task RequestRefreshQueuesSitemapsReadMoreThanADayAgo()
    {
        await Walked(1);
        _time.Advance(TimeSpan.FromHours(25));

        (await Store.RequestRefresh(Host, SiteSeeder.FreshFor, default)).Should().BeFalse();

        (await Store.ClaimNext(Lease, default))!.Host.Should().Be(Host);
    }

    [Fact]
    public async Task RequestRefreshDuringARunningWalkDoesNotStartASecondOne()
    {
        await Store.Enqueue(Host, default);
        var claim = (await Store.ClaimNext(Lease, default))!;
        _time.Advance(TimeSpan.FromMinutes(1));

        await Store.RequestRefresh(Host, SiteSeeder.FreshFor, default);

        (await Store.Complete(claim, Urls(1), default)).Should().BeTrue();
        (await Store.ClaimNext(Lease, default)).Should().BeNull();
    }
}
