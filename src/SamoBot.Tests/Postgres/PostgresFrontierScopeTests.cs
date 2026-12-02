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

    [Fact]
    public async Task ASeedThatRedirectsToItsWwwVariantAllowsItRequestsItsSitemapsAndReopensSeedingFromTheStart()
    {
        var url = await ClaimOneOf("https://a.example/", """["a.example"]""", true, RedirectScope.WwwVariant);
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "CrawlJobs" SET "SitemapSeededAt" = @now, "SitemapSeedCursor" = 9 WHERE "Id" = @id RETURNING 1""", new { now = TestData.Now, id = url.CrawlJobId });

        await Frontier().Complete(url, new Redirected("https://www.a.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().Contain("www.a.example");
        var job = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "CrawlJobs" WHERE "Id" = @id""", new { id = url.CrawlJobId });
        ((object?)job.SitemapSeededAt).Should().BeNull();
        ((long)job.SitemapSeedCursor).Should().Be(0);
        var requests = await PostgresTestData.Scalar<long>(
            postgres.DataSource, """SELECT count(*) FROM "SitemapRequests" WHERE "Host" = 'www.a.example' AND "CompletedAt" IS NULL""");
        requests.Should().Be(1);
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
