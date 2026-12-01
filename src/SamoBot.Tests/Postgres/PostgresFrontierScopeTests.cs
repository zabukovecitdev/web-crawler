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

    private async Task<ClaimedUrl> ClaimOneOf(string mode, string url, string allowedHosts)
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, mode, allowedHosts);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, url);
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

    [Fact]
    public async Task ClaimCarriesTheModeOfTheJob()
    {
        var url = await ClaimOneOf("Site", "https://a.example/", """["a.example"]""");

        url.Mode.Should().Be(CrawlMode.Site);
    }

    [Fact]
    public async Task APageSeedThatRedirectsToAnotherHostAllowsThatHostAndAddsTheTarget()
    {
        var url = await ClaimOneOf("Page", "https://a.example/", """["a.example"]""");

        await Frontier().Complete(url, new Redirected("https://b.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().Contain("b.example");
        var count = await PostgresTestData.Scalar<long>(
            postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" WHERE "NormalizedUrl" = 'https://b.example/'""");
        count.Should().Be(1);
    }

    [Fact]
    public async Task ASiteSeedThatRedirectsToItsWwwVariantAllowsItRequestsItsSitemapsAndReopensSeeding()
    {
        var url = await ClaimOneOf("Site", "https://a.example/", """["a.example"]""");
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "CrawlJobs" SET "SitemapSeededAt" = @now WHERE "Id" = @id RETURNING 1""", new { now = TestData.Now, id = url.CrawlJobId });

        await Frontier().Complete(url, new Redirected("https://www.a.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().Contain("www.a.example");
        var job = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "CrawlJobs" WHERE "Id" = @id""", new { id = url.CrawlJobId });
        ((object?)job.SitemapSeededAt).Should().BeNull();
        var requests = await PostgresTestData.Scalar<long>(
            postgres.DataSource, """SELECT count(*) FROM "SitemapRequests" WHERE "Host" = 'www.a.example' AND "CompletedAt" IS NULL""");
        requests.Should().Be(1);
    }

    [Theory]
    [InlineData("Site")]
    [InlineData("Spider")]
    public async Task ASeedThatRedirectsToAnUnrelatedHostAllowsNothingAndAddsNothing(string mode)
    {
        var url = await ClaimOneOf(mode, "https://a.example/", """["a.example"]""");

        await Frontier().Complete(url, new Redirected("https://b.example/").ToUpdate(url, TestData.Now), Fetch(), default);

        (await AllowedHostsOf(url.CrawlJobId)).Should().NotContain("b.example");
        var count = await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" """);
        count.Should().Be(1);
    }
}
