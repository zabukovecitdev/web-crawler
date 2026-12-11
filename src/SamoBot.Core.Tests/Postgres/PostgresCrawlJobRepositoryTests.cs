using FluentAssertions;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresCrawlJobRepositoryTests(PostgresFixture postgres) : IAsyncLifetime
{
    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresCrawlJobRepository Jobs() => new(postgres.DataSource);

    private Task<long> Count(string sql) => PostgresTestData.Scalar<long>(postgres.DataSource, sql);

    [Fact]
    public async Task InsertOrGetStoresTheJobWithItsSeedAndReadsEveryField()
    {
        var job = TestJobs.Site("https://a.example/docs", maxPages: 25);

        var stored = await Jobs().InsertOrGet(job, default);

        stored.Id.Should().BePositive();
        stored.Should().BeEquivalentTo(job, options => options.Excluding(j => j.Id));
        var seed = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "DiscoveredUrls" WHERE "CrawlJobId" = @id""", new { id = stored.Id });
        ((string)seed.NormalizedUrl).Should().Be("https://a.example/docs");
        ((bool)seed.IsSeed).Should().BeTrue();
        (await Count("""SELECT count(*) FROM "Hosts" WHERE "Host" = 'a.example'""")).Should().Be(1);
    }

    [Fact]
    public async Task InsertOrGetOfASecondJobWithTheSameKeyReturnsTheFirstAndInsertsNothing()
    {
        var first = await Jobs().InsertOrGet(TestJobs.Page(), default);

        var second = await Jobs().InsertOrGet(TestJobs.Page(), default);

        second.Token.Should().Be(first.Token);
        (await Count("""SELECT count(*) FROM "CrawlJobs" """)).Should().Be(1);
        (await Count("""SELECT count(*) FROM "DiscoveredUrls" """)).Should().Be(1);
    }

    [Fact]
    public async Task RetireFreesTheKeySoANewJobCanTakeIt()
    {
        var first = await Jobs().InsertOrGet(TestJobs.Page(), default);

        await Jobs().Retire(first.Id, default);
        var second = await Jobs().InsertOrGet(TestJobs.Page(), default);

        second.Token.Should().NotBe(first.Token);
        (await Jobs().FindByKey(first.IdempotencyKey, default))!.Token.Should().Be(second.Token);
        (await Jobs().FindByToken(first.Token, default))!.IdempotencyKey.Should().BeEmpty();
    }

    [Fact]
    public async Task FindReturnsNullForAnUnknownTokenOrKey()
    {
        (await Jobs().FindByToken(Guid.NewGuid(), default)).Should().BeNull();
        (await Jobs().FindByKey(new string('0', 64), default)).Should().BeNull();
    }

    [Fact]
    public async Task CountActiveCountsSeedingAndRunningJobsOfTheOwner()
    {
        await Jobs().InsertOrGet(TestJobs.Site(), default);
        await Jobs().InsertOrGet(TestJobs.Page("https://b.example/"), default);
        var cancelled = await Jobs().InsertOrGet(TestJobs.Page("https://c.example/"), default);
        cancelled.Cancel(TestData.Now);
        await Jobs().Cancel(cancelled, default);

        (await Jobs().CountActive("owner", default)).Should().Be(2);
        (await Jobs().CountActive("someone-else", default)).Should().Be(0);
    }

    [Fact]
    public async Task CancelStopsAnActiveJobOnlyOnce()
    {
        var job = await Jobs().InsertOrGet(TestJobs.Page(), default);
        job.Cancel(TestData.Now);

        var first = await Jobs().Cancel(job, default);
        var again = await Jobs().Cancel(job, default);

        (first, again).Should().Be((true, false));
        (await Jobs().FindByToken(job.Token, default))!.Status.Should().Be(CrawlJobStatus.Cancelled);
    }

    [Fact]
    public async Task FinishJobsCompletesAJobWithPagesAndFailsAJobWithoutAny()
    {
        var withPage = await Jobs().InsertOrGet(TestJobs.Page(), default);
        var empty = await Jobs().InsertOrGet(TestJobs.Page("https://b.example/"), default);
        await PostgresTestData.Scalar<int>(postgres.DataSource, """UPDATE "DiscoveredUrls" SET "Status" = 'Done' RETURNING 1""");
        await InsertPage(withPage.Id);

        var finished = await Jobs().FinishJobs(TestData.Now, default);

        finished.Should().Be(2);
        (await Jobs().FindByToken(withPage.Token, default))!.Status.Should().Be(CrawlJobStatus.Completed);
        var failed = (await Jobs().FindByToken(empty.Token, default))!;
        failed.Status.Should().Be(CrawlJobStatus.Failed);
        failed.CompletedAt.Should().Be(TestData.Now);
    }

    [Theory]
    [InlineData("Idle")]
    [InlineData("InFlight")]
    public async Task FinishJobsLeavesAJobWithPendingUrlsRunning(string status)
    {
        var job = await Jobs().InsertOrGet(TestJobs.Page(), default);
        await PostgresTestData.Scalar<int>(postgres.DataSource, """UPDATE "DiscoveredUrls" SET "Status" = @status RETURNING 1""", new { status });

        (await Jobs().FinishJobs(TestData.Now, default)).Should().Be(0);
        (await Jobs().FindByToken(job.Token, default))!.Status.Should().Be(CrawlJobStatus.Running);
    }

    [Fact]
    public async Task FinishJobsIgnoresAJobThatIsStillSeeding()
    {
        var job = await Jobs().InsertOrGet(TestJobs.Site(), default);
        await PostgresTestData.Scalar<int>(postgres.DataSource, """UPDATE "DiscoveredUrls" SET "Status" = 'Done' RETURNING 1""");

        (await Jobs().FinishJobs(TestData.Now, default)).Should().Be(0);
        (await Jobs().FindByToken(job.Token, default))!.Status.Should().Be(CrawlJobStatus.Seeding);
    }

    [Fact]
    public async Task DeleteExpiredRemovesExpiredJobsWithTheirUrlsAndPages()
    {
        var old = await Jobs().InsertOrGet(TestJobs.Page(), default);
        await InsertPage(old.Id);
        var fresh = await Jobs().InsertOrGet(TestJobs.Page("https://b.example/"), default);

        var deleted = await Jobs().DeleteExpired(old.ExpiresAt.AddSeconds(1), 10, default);

        deleted.Should().Be(2);
        (await Jobs().DeleteExpired(fresh.ExpiresAt.AddDays(-1), 10, default)).Should().Be(0);
        (await Count("""SELECT count(*) FROM "Pages" """)).Should().Be(0);
        (await Count("""SELECT count(*) FROM "DiscoveredUrls" """)).Should().Be(0);
    }

    [Fact]
    public async Task ListReturnsTheOwnersJobsNewestFirstBeforeTheGivenId()
    {
        var a = await Jobs().InsertOrGet(TestJobs.Page("https://a.example/"), default);
        var b = await Jobs().InsertOrGet(TestJobs.Page("https://b.example/"), default);
        var c = await Jobs().InsertOrGet(TestJobs.Page("https://c.example/"), default);
        var spec = TestJobs.Spec("https://d.example/");
        await Jobs().InsertOrGet(CrawlJob.Create(spec, "someone-else", TestData.Now, TestJobs.Limits.Retention), default);

        var top = await Jobs().List("owner", 0, 2, default);
        var rest = await Jobs().List("owner", b.Id, 10, default);

        top.Select(job => job.Token).Should().Equal(c.Token, b.Token);
        rest.Select(job => job.Token).Should().Equal(a.Token);
        top[0].Url.Should().Be("https://c.example/");
    }

    private Task<int> InsertPage(int jobId) =>
        PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """
            INSERT INTO "Pages" ("CrawlJobId", "DiscoveredUrlId", "Url", "NormalizedUrl", "StatusCode", "Markdown", "ContentHash", "FetchedAt")
            SELECT "CrawlJobId", "Id", "Url", "NormalizedUrl", 200, '# Page', repeat('a', 64), @now FROM "DiscoveredUrls" WHERE "CrawlJobId" = @jobId
            RETURNING 1
            """,
            new { jobId, now = TestData.Now });
}
