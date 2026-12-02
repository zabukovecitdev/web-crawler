using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresFrontierScopeTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Hold = TimeSpan.FromSeconds(30);

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresUrlFrontier Frontier() => new(postgres.DataSource, _time);

    private async Task<ClaimedUrl> ClaimOneOf(string url, string allowedHosts, bool seedFromSitemap, RedirectScope redirectScope, bool isSeed = true)
    {
        var settings = new CrawlSettings { SeedFromSitemap = seedFromSitemap, RedirectScope = redirectScope };
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "site", allowedHosts, settings);
        var id = await PostgresTestData.InsertUrl(postgres.DataSource, job, url);
        await PostgresTestData.SetSeed(postgres.DataSource, id, isSeed);
        return (await Frontier().Claim(1, Lease, Hold, default)).Single();
    }

    private Task<string> AllowedHostsOf(int jobId) => PostgresTestData.Scalar<string>(
        postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" WHERE "Id" = @jobId""", new { jobId });

    private static FetchRecord Fetch() => new()
    {
        FetchedAt = TestData.Now,
        StatusCode = 301,
        ContentLength = 0,
        ResponseTimeMs = 42
    };

    [Theory]
    [InlineData(RedirectScope.SameHost)]
    [InlineData(RedirectScope.WwwVariant)]
    [InlineData(RedirectScope.AnyHost)]
    public async Task ClaimCarriesTheSettingsOfTheJob(RedirectScope scope)
    {
        var url = await ClaimOneOf("https://a.example/", """["a.example"]""", true, scope);

        url.Settings.Should().Be(new CrawlSettings { SeedFromSitemap = true, RedirectScope = scope });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ClaimCarriesTheSeedMarkOfTheUrl(bool isSeed)
    {
        var url = await ClaimOneOf("https://a.example/", """["a.example"]""", false, RedirectScope.SameHost, isSeed);

        url.IsSeed.Should().Be(isSeed);
    }

    private async Task WwwRedirectOfASiteJob(string? request = null, object? parameters = null)
    {
        var url = await ClaimOneOf("https://a.example/", """["a.example"]""", true, RedirectScope.WwwVariant);
        if (request is not null)
        {
            await PostgresTestData.Scalar<int>(postgres.DataSource, request, parameters);
        }

        await Frontier().Complete(url, new Redirected("https://www.a.example/").ToUpdate(url, TestData.Now), Fetch(), default);
    }

    private Task<int> OpenRequests() => PostgresTestData.Scalar<int>(
        postgres.DataSource, """SELECT count(*)::int FROM "SitemapRequests" WHERE "Host" = 'www.a.example' AND "CompletedAt" IS NULL""");

    [Fact]
    public async Task ASeedThatRedirectsToItsWwwVariantAllowsItRequestsItsSitemapsAndKeepsTheSeededApexAsItIs()
    {
        var url = await ClaimOneOf("https://a.example/", """["a.example"]""", true, RedirectScope.WwwVariant);
        await PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """INSERT INTO "JobSeedHosts" ("JobId", "Host", "Cursor", "Inserted", "SeededAt") VALUES (@id, 'a.example', 9, 4, @now) RETURNING 1""",
            new { id = url.CrawlJobId, now = TestData.Now });

        await Frontier().Complete(url, new Redirected("https://www.a.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().Contain("www.a.example");
        var job = await new PostgresCrawlJobRepository(postgres.DataSource).Find(url.CrawlJobId, default);
        job!.SitemapSeededAt.Should().BeNull();
        var apex = await PostgresTestData.Row(postgres.DataSource, """SELECT "Cursor", "Inserted" FROM "JobSeedHosts" WHERE "JobId" = @id""", new { id = url.CrawlJobId });
        ((long)apex.Cursor, (int)apex.Inserted).Should().Be((9L, 4));
        (await OpenRequests()).Should().Be(1);
    }

    [Fact]
    public async Task AWwwRedirectRequestsASitemapThatWasReadMoreThanADayAgoAgain()
    {
        await WwwRedirectOfASiteJob(
            """INSERT INTO "SitemapRequests" ("Host", "RequestedAt", "CompletedAt") VALUES ('www.a.example', @old, @old) RETURNING 1""",
            new { old = TestData.Now.AddHours(-25) });

        (await OpenRequests()).Should().Be(1);
    }

    [Fact]
    public async Task AWwwRedirectLeavesASitemapThatWasReadWithinTheLastDayAlone()
    {
        await WwwRedirectOfASiteJob(
            """INSERT INTO "SitemapRequests" ("Host", "RequestedAt", "CompletedAt") VALUES ('www.a.example', @recent, @recent) RETURNING 1""",
            new { recent = TestData.Now.AddHours(-1) });

        (await OpenRequests()).Should().Be(0);
    }

    [Fact]
    public async Task AWwwRedirectLeavesAHostWhoseWalkGaveUpAloneSoItIsNotRetriedForEver()
    {
        await WwwRedirectOfASiteJob(
            """INSERT INTO "SitemapRequests" ("Host", "RequestedAt", "Attempts") VALUES ('www.a.example', @old, 5) RETURNING 1""",
            new { old = TestData.Now.AddDays(-2) });

        var attempts = await PostgresTestData.Scalar<int>(postgres.DataSource, """SELECT "Attempts" FROM "SitemapRequests" WHERE "Host" = 'www.a.example'""");
        attempts.Should().Be(5);
    }

    [Fact]
    public async Task AWwwVariantRedirectOfAJobThatDoesNotSeedFromTheSitemapRequestsNoSitemap()
    {
        var url = await ClaimOneOf("https://c.example/", """["c.example"]""", false, RedirectScope.WwwVariant);

        await Frontier().Complete(url, new Redirected("https://www.c.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().Contain("www.c.example");
        var requests = await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "SitemapRequests" WHERE "Host" = 'www.c.example'""");
        requests.Should().Be(0);
    }
}
