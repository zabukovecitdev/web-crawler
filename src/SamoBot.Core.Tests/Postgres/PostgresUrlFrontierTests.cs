using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresUrlFrontierTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Hold = TimeSpan.FromSeconds(30);

    private static readonly string[] LinkTargets = ["https://a.example/1", "https://other.example/x", "https://a.example/2", "https://a.example/3"];

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresUrlFrontier Frontier() => new(postgres.DataSource, _time);

    [Fact]
    public async Task ClaimParallelCallsReturnNoCommonUrl()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource, allowedHosts: "[]");
        for (var i = 0; i < 12; i++)
        {
            await PostgresTestData.InsertUrl(postgres.DataSource, job, $"https://h{i}.example/");
        }

        var results = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Frontier().Claim(12, Lease, Hold, default)));

        var ids = results.SelectMany(r => r).Select(u => u.Id).ToList();
        ids.Should().OnlyHaveUniqueItems();
        ids.Should().NotBeEmpty();
    }

    [Fact]
    public async Task ClaimGivesOneUrlPerHostAndThenWaitsForTheHostDelay()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/deep", depth: 2);
        var first = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/", depth: 0);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/mid", depth: 1);

        var claimed = await Frontier().Claim(10, Lease, Hold, default);
        await Frontier().Complete(claimed[0], new Succeeded().ToUpdate(claimed[0], TestData.Now), Page(), default);
        var immediately = await Frontier().Claim(10, Lease, Hold, default);
        _time.Advance(TimeSpan.FromSeconds(2));
        var afterDelay = await Frontier().Claim(10, Lease, Hold, default);

        claimed.Select(u => u.Id).Should().Equal(first);
        immediately.Should().BeEmpty();
        afterDelay.Should().ContainSingle().Which.Url.Should().Be("https://a.example/mid");
    }

    [Fact]
    public async Task ClaimDoesNotReturnUrlsOfACancelledJob()
    {
        var paused = await PostgresTestData.InsertJob(postgres.DataSource, status: "Cancelled");
        await PostgresTestData.InsertUrl(postgres.DataSource, paused, "https://a.example/");

        (await Frontier().Claim(10, Lease, Hold, default)).Should().BeEmpty();
    }

    [Fact]
    public async Task ClaimReturnsTheUrlAgainAfterTheLeaseExpires()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        var id = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/");

        var first = await Frontier().Claim(10, Lease, Hold, default);
        _time.Advance(TimeSpan.FromSeconds(30));
        var whileLeased = await Frontier().Claim(10, Lease, Hold, default);
        _time.Advance(TimeSpan.FromMinutes(2));
        var afterExpiry = await Frontier().Claim(10, Lease, Hold, default);

        first.Should().ContainSingle().Which.Id.Should().Be(id);
        whileLeased.Should().BeEmpty();
        afterExpiry.Should().ContainSingle().Which.Id.Should().Be(id);
    }

    [Fact]
    public async Task ClaimIsNotBlockedByHostsWithoutDueUrls()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource, allowedHosts: "[]");
        for (var i = 0; i < 25; i++)
        {
            await PostgresTestData.InsertUrl(
                postgres.DataSource, job, $"https://later{i}.example/", nextCrawlAt: TestData.Now.AddDays(1));
        }

        var due = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://due.example/");

        var claimed = await Frontier().Claim(5, Lease, Hold, default);

        claimed.Should().ContainSingle().Which.Id.Should().Be(due);
    }

    [Fact]
    public async Task ClaimReturnsTheCrawlDelayOfTheHost()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/");
        await PostgresTestData.Scalar<int>(
            postgres.DataSource, """UPDATE "Hosts" SET "CrawlDelayMs" = 2500 WHERE "Host" = 'a.example' RETURNING 1""");

        var claimed = await Frontier().Claim(1, Lease, Hold, default);

        claimed.Should().ContainSingle().Which.CrawlDelayMs.Should().Be(2500);
    }

    private async Task<ClaimedUrl> ClaimOne(string url, int depth = 0)
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, url, depth);
        return (await Frontier().Claim(1, Lease, Hold, default)).Single();
    }

    private static CrawledPage Page(params NewUrl[] links) => new(
        200,
        new PageContent
        {
            Url = "https://a.example/",
            NormalizedUrl = "https://a.example/",
            Title = "Home",
            StatusCode = 200,
            Markdown = "# Home",
            ContentHash = new string('a', 64)
        },
        null,
        links);

    [Fact]
    public async Task CompleteStoresThePageAndMarksTheUrlDoneInOneStep()
    {
        var url = await ClaimOne("https://a.example/");

        await Frontier().Complete(url, new Succeeded().ToUpdate(url, TestData.Now), Page(), default);

        var row = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "DiscoveredUrls" WHERE "Id" = @id""", new { id = url.Id });
        ((string)row.Status).Should().Be("Done");
        ((DateTimeOffset)row.LastCrawlAt).Should().Be(TestData.Now);
        ((int)row.LastStatusCode).Should().Be(200);
        ((object?)row.LeaseUntil).Should().BeNull();
        var page = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "Pages" WHERE "DiscoveredUrlId" = @id""", new { id = url.Id });
        ((string)page.Markdown).Should().Be("# Home");
        ((string)page.Title).Should().Be("Home");
        ((int)page.CrawlJobId).Should().Be(url.CrawlJobId);
    }

    [Fact]
    public async Task CompleteOfASkippedPageStoresTheReasonAndNoPage()
    {
        var url = await ClaimOne("https://a.example/");

        await Frontier().Complete(url, new Succeeded().ToUpdate(url, TestData.Now), CrawledPage.Without(200, "noindex"), default);

        (await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "SkipReason" FROM "DiscoveredUrls" """)).Should().Be("noindex");
        (await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "Pages" """)).Should().Be(0);
    }

    [Fact]
    public async Task CompleteQueuesTheLinksOnAllowedHostsUpToTheLimitOfTheJob()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource, maxUrls: 3);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/");
        var url = (await Frontier().Claim(1, Lease, Hold, default)).Single();
        var links = LinkTargets
            .Select(link => new NewUrl(job, link, link, new Uri(link).Authority, 1))
            .ToArray();

        await Frontier().Complete(url, new Succeeded().ToUpdate(url, TestData.Now), Page(links), default);

        var urls = await PostgresTestData.Rows<string>(postgres.DataSource, """SELECT "NormalizedUrl" FROM "DiscoveredUrls" ORDER BY "Id" """);
        urls.Should().Equal("https://a.example/", "https://a.example/1", "https://a.example/2");
    }

    [Fact]
    public async Task CompleteOfADisabledUrlWithoutPageStoresReasonAndNoNextCrawl()
    {
        var url = await ClaimOne("https://a.example/");

        await Frontier().Complete(url, new Disabled("robots").ToUpdate(url, TestData.Now), null, default);

        var row = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "DiscoveredUrls" WHERE "Id" = @id""", new { id = url.Id });
        ((string)row.Status).Should().Be("Disabled");
        ((string)row.FailReason).Should().Be("robots");
        ((object?)row.NextCrawlAt).Should().BeNull();
        ((object?)row.LastCrawlAt).Should().BeNull();
    }

    [Fact]
    public async Task CompleteOfABlockedUrlDisablesItAndNeverClaimsItAgain()
    {
        var url = await ClaimOne("https://a.example/");

        await Frontier().Complete(url, new Blocked().ToUpdate(url, TestData.Now), null, default);
        _time.Advance(TimeSpan.FromDays(30));

        var row = await PostgresTestData.Row(postgres.DataSource, """SELECT * FROM "DiscoveredUrls" WHERE "Id" = @id""", new { id = url.Id });
        ((string)row.Status).Should().Be("Disabled");
        ((string)row.FailReason).Should().Be("blocked-address");
        (await Frontier().Claim(10, Lease, Hold, default)).Should().BeEmpty();
    }

    [Fact]
    public async Task CompleteOfARedirectAddsTheTargetAtTheSameDepthWithItsHostRow()
    {
        var url = await ClaimOne("https://a.example/old", depth: 1);

        await Frontier().Complete(url, new Redirected("/new").ToUpdate(url, TestData.Now), null, default);

        var target = await PostgresTestData.Row(
            postgres.DataSource, """SELECT * FROM "DiscoveredUrls" WHERE "NormalizedUrl" = 'https://a.example/new'""");
        ((int)target.Depth).Should().Be(1);
        ((string)target.Status).Should().Be("Idle");
        ((int)target.CrawlJobId).Should().Be(url.CrawlJobId);
    }

    [Fact]
    public async Task CompleteOfAnOffSiteRedirectDoesNotAddTheTarget()
    {
        var url = await ClaimOne("https://a.example/old");

        await Frontier().Complete(url, new Redirected("https://elsewhere.example/").ToUpdate(url, TestData.Now), null, default);

        (await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" """)).Should().Be(1);
    }

    [Fact]
    public async Task ASeedThatRedirectsToItsWwwVariantAllowsThatHost()
    {
        var settings = new CrawlSettings { RedirectScope = RedirectScope.WwwVariant };
        var job = await PostgresTestData.InsertJob(postgres.DataSource, settings: settings);
        var seed = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/");
        await PostgresTestData.SetSeed(postgres.DataSource, seed);
        var url = (await Frontier().Claim(1, Lease, Hold, default)).Single();

        await Frontier().Complete(url, new Redirected("https://www.a.example/").ToUpdate(url, TestData.Now), null, default);

        var allowed = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" """);
        allowed.Should().Contain("www.a.example");
        (await PostgresTestData.Scalar<long>(postgres.DataSource, """SELECT count(*) FROM "DiscoveredUrls" WHERE "Host" = 'www.a.example'""")).Should().Be(1);
    }
}
