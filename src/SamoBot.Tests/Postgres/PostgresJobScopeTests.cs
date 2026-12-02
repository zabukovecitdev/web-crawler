using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresJobScopeTests(PostgresFixture postgres) : IAsyncLifetime
{
    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresUrlFrontier Frontier() => new(postgres.DataSource, _time);

    private static NewUrl Url(int job, string url, int depth = 0)
    {
        var uri = new Uri(url);
        return new NewUrl(job, url, url, uri.Authority, depth);
    }

    private Task<IReadOnlyList<string>> Stored() =>
        PostgresTestData.Rows<string>(postgres.DataSource, """SELECT "NormalizedUrl" FROM "DiscoveredUrls" ORDER BY "Id" """);

    private static readonly CrawlSettings Site = new() { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant };

    private static readonly CrawlSettings AnyHost = new() { RedirectScope = RedirectScope.AnyHost };

    private async Task<ClaimedUrl> ClaimOne(int job, string url, bool isSeed = true)
    {
        var id = await PostgresTestData.InsertUrl(postgres.DataSource, job, url);
        await PostgresTestData.SetSeed(postgres.DataSource, id, isSeed);
        return (await Frontier().Claim(10, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(30), default)).Single();
    }

    [Theory]
    [InlineData(false, new[] { "https://a.example/" })]
    [InlineData(true, new[] { "https://a.example/", "https://other.example/" })]
    public async Task AUrlOfAnotherHostIsStoredOnlyWhenTheJobFollowsExternalLinks(bool follow, string[] expected)
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "spider", settings: new CrawlSettings { FollowExternalLinks = follow });

        await Frontier().AddSeeds(job, [Url(job, "https://a.example/"), Url(job, "https://other.example/")], default);

        (await Stored()).Should().Equal(expected);
    }

    [Fact]
    public async Task AnAnyHostJobDropsAUrlOfAnotherHostUnlessARedirectAllowedItsHost()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "page", settings: AnyHost);

        await Frontier().AddSeeds(job, [Url(job, "https://a.example/", 0), Url(job, "https://www.a.example/", 0)], default);

        (await Stored()).Should().Equal("https://a.example/");
    }

    [Fact]
    public async Task ARedirectOfAnAnyHostJobToAnotherHostIsStoredAtDepthZeroAndCrawledNext()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "page", settings: AnyHost);
        var seed = await ClaimOne(job, "http://a.example/");

        await Frontier().Complete(seed, new Redirected("https://www.a.example/").ToUpdate(seed, TestData.Now), null, default);

        _time.Advance(TimeSpan.FromSeconds(5));
        var next = (await Frontier().Claim(10, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(30), default)).Single();
        (next.Url, next.Depth).Should().Be(("https://www.a.example/", 0));
    }

    [Fact]
    public async Task AWwwVariantJobAddsTheWwwHostItsSeedRedirectsToAndStoresTheTarget()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "site", settings: Site);
        var seed = await ClaimOne(job, "https://a.example/");

        await Frontier().Complete(seed, new Redirected("https://www.a.example/").ToUpdate(seed, TestData.Now), null, default);

        (await Stored()).Should().Equal("https://a.example/", "https://www.a.example/");
        var hosts = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" WHERE "Id" = @job""", new { job });
        hosts.Should().Contain("a.example").And.Contain("www.a.example");
    }

    [Fact]
    public async Task AWwwVariantJobAddsTheRedirectHostOnlyOnce()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "site", """["a.example","www.a.example"]""", Site);
        var seed = await ClaimOne(job, "https://a.example/");

        await Frontier().Complete(seed, new Redirected("https://www.a.example/").ToUpdate(seed, TestData.Now), null, default);

        var hosts = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" WHERE "Id" = @job""", new { job });
        hosts.Split("www.a.example").Should().HaveCount(2);
    }

    [Fact]
    public async Task AWwwVariantJobDropsARedirectToAnotherSite()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "site", settings: Site);
        var seed = await ClaimOne(job, "https://a.example/");

        await Frontier().Complete(seed, new Redirected("https://other.example/").ToUpdate(seed, TestData.Now), null, default);

        (await Stored()).Should().Equal("https://a.example/");
    }

    [Fact]
    public async Task ASitemapUrlOfAnAnyHostJobThatRedirectsToAnotherHostAddsNoHostAndStoresNoTarget()
    {
        var sitemapSettings = new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.AnyHost };
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "docs", settings: sitemapSettings);
        var sitemapUrl = await ClaimOne(job, "https://a.example/from-sitemap", isSeed: false);

        await Frontier().Complete(sitemapUrl, new Redirected("https://foreign.example/").ToUpdate(sitemapUrl, TestData.Now), null, default);

        (await Stored()).Should().Equal("https://a.example/from-sitemap");
        var hosts = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" WHERE "Id" = @job""", new { job });
        hosts.Should().NotContain("foreign.example");
    }

    [Fact]
    public async Task ARedirectChainOfASeedStoresEveryHopWithItsCountAndTheSeedMark()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "page", settings: AnyHost);
        var seed = await ClaimOne(job, "http://a.example/");
        await Frontier().Complete(seed, new Redirected("https://www.a.example/").ToUpdate(seed, TestData.Now), null, default);
        _time.Advance(TimeSpan.FromSeconds(5));
        var second = (await Frontier().Claim(10, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(30), default)).Single();

        (second.IsSeed, second.RedirectHops).Should().Be((true, 1));
    }

    [Fact]
    public async Task OnlyTheSeedsOfAJobAreMarkedAsSeedsWhenTheyAreAdded()
    {
        var job = await PostgresTestData.InsertModeJob(postgres.DataSource, "spider", settings: new CrawlSettings { FollowExternalLinks = true });
        var seeds = new CrawlJob { Id = job, SeedUrls = ["https://a.example/"] }.ToSeedUrls();

        await Frontier().AddSeeds(job, [.. seeds, Url(job, "https://a.example/x", 1)], default);

        var marks = await PostgresTestData.Rows<bool>(postgres.DataSource, """SELECT "IsSeed" FROM "DiscoveredUrls" ORDER BY "Id" """);
        marks.Should().Equal(true, false);
    }
}
