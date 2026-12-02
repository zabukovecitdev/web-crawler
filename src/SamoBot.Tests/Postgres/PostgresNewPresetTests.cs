using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Adapters.Postgres;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresNewPresetTests(PostgresFixture postgres) : IAsyncLifetime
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

    private PostgresCrawlJobRepository Jobs => new(postgres.DataSource);

    private PostgresUrlFrontier Frontier => new(postgres.DataSource, _time);

    private PostgresSitemapStore Sitemaps => new(postgres.DataSource, _time);

    private PostgresSiteSeedStore Seeds => new(postgres.DataSource, _time);

    private static readonly CrawlLimits Limits = new();

    private static CrawlPresetOptions DocsPresets() => new ConfigurationBuilder()
        .AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Crawler:Modes:docs:Defaults:MaxDepth"] = "2",
            ["Crawler:Modes:docs:Defaults:MaxUrls"] = "100",
            ["Crawler:Modes:docs:Defaults:SeedFromSitemap"] = "true"
        })
        .Build()
        .GetSection("Crawler")
        .Get<CrawlPresetOptions>()!;

    private async Task<CrawlJob> StartedDocsJob()
    {
        var request = new CreateCrawlRequest { Mode = "docs", Url = $"https://{Host}/start" };
        var input = CrawlRequestMapper.ToNewJob(request, null, DocsPresets(), Limits).Value;
        return await Started(input.Settings, input.Mode);
    }

    private async Task<CrawlJob> Started(CrawlSettings settings, string mode)
    {
        var running = TestJobs.From(settings with { MaxUrls = Limits.Cap(settings.MaxUrls) }, CrawlJobStatus.Running, mode);
        return (await Jobs.Find(await Jobs.Insert(running, default), default))!;
    }

    private async Task Walked(int count)
    {
        await Sitemaps.Enqueue(Host, default);
        var claim = (await Sitemaps.ClaimNext(Lease, default))!;
        var entries = Enumerable.Range(0, count).Select(i => new SitemapEntry($"https://{Host}/p{i}", $"https://{Host}/p{i}", null)).ToList();
        var file = new SitemapFile(Host, $"https://{Host}/s.xml", null, SitemapKind.UrlSet, count, TestData.Now);
        await Sitemaps.Complete(claim, new SitemapWalkResult([new SitemapFileContent(file, entries)], false), default);
    }

    private static NewUrl Url(int jobId, string url)
    {
        var uri = new Uri(url);
        return new NewUrl(jobId, url, url, uri.Authority, 0);
    }

    [Fact]
    public async Task ThePresetOfTheConfigurationBecomesTheSettingsOfTheJob()
    {
        var job = await StartedDocsJob();

        (job.Mode, job.Settings).Should().Be(("docs", new CrawlSettings { MaxDepth = 2, MaxUrls = 100, SeedFromSitemap = true }));
    }

    [Fact]
    public async Task TheFrontierKeepsTheCrawlOnTheHostAndTheRedirectOnTheHostToo()
    {
        var job = await StartedDocsJob();

        await Frontier.AddSeeds(job.Id, [Url(job.Id, $"https://{Host}/start"), Url(job.Id, "https://other.example/")], default);

        var claimed = (await Frontier.Claim(10, Lease, TimeSpan.FromSeconds(30), default)).Should().ContainSingle().Subject;
        claimed.Url.Should().Be($"https://{Host}/start");
        new Redirected("https://www.a.example/").ToUpdate(claimed, TestData.Now).AllowedHost.Should().BeNull();
    }

    [Fact]
    public async Task TheJobIsNotCompletedBeforeItsSitemapIsSeededAndSeedsUpToItsUrlLimit()
    {
        var job = await StartedDocsJob();
        await Walked(150);

        (await Jobs.CompleteFinishedJobs(TestData.Now, default)).Should().BeEmpty();
        await Seeds.SeedReady(SitemapBatchHandler.MaxAttempts, default);

        var stored = await PostgresTestData.Scalar<int>(
            postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "CrawlJobId" = @id""", new { id = job.Id });
        stored.Should().Be(100);
    }

    [Fact]
    public async Task ASitemapUrlThatRedirectsToAnotherHostNeverExpandsTheHostsOfAnAnyHostPresetThatSeedsFromTheSitemap()
    {
        var job = await Started(new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.AnyHost }, "docs");
        await Walked(2);
        await Seeds.SeedReady(SitemapBatchHandler.MaxAttempts, default);
        var sitemapUrl = (await Frontier.Claim(10, Lease, TimeSpan.FromSeconds(30), default)).First();

        await Frontier.Complete(sitemapUrl, new Redirected("https://foreign.example/").ToUpdate(sitemapUrl, TestData.Now), null, default);

        sitemapUrl.IsSeed.Should().BeFalse();
        var hosts = await PostgresTestData.Scalar<string>(postgres.DataSource, """SELECT "AllowedHosts" FROM "CrawlJobs" WHERE "Id" = @id""", new { id = job.Id });
        hosts.Should().NotContain("foreign.example");
        var stored = await PostgresTestData.Scalar<int>(postgres.DataSource, """SELECT count(*)::int FROM "DiscoveredUrls" WHERE "Host" = 'foreign.example'""");
        stored.Should().Be(0);
    }

    [Fact]
    public async Task TheStatusDiscoversThenRunsAndReportsTheUrlLimit()
    {
        var job = await StartedDocsJob();
        var before = CrawlStatusService.Describe(job, null, CrawlStatusService.SeedingOf(job));
        await Walked(2);
        await Seeds.SeedReady(SitemapBatchHandler.MaxAttempts, default);
        var seeded = (await Jobs.Find(job.Id, default))!;

        var after = CrawlStatusService.Describe(seeded, null, CrawlStatusService.SeedingOf(seeded));

        (before.Word, after.Word, after.Done).Should().Be(("discovering", "running", false));
        CrawlStatusDto.From(seeded, after, JobLinkSummary.Empty, null).Limit.Should().Be(100);
    }
}
