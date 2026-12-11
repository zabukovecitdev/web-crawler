using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Adapters;
using SamoBot.Core;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Ports;
using SamoBot.Core.Sitemaps;
using SamoBot.Core.Tests.Fakes;
using SamoBot.Core.Tests.Postgres;

namespace SamoBot.Core.Tests.EndToEnd;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class CrawlJobTests(PostgresFixture postgres) : IAsyncLifetime
{
    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private ServiceProvider Build()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Database:ConnectionString"] = postgres.ConnectionString,
            ["Crawler:AllowPrivateAddresses"] = "true"
        }).Build();

        return new ServiceCollection()
            .AddLogging()
            .AddSingleton<TimeProvider>(_time)
            .AddSamoBotCore()
            .AddSamoBotAdapters(configuration)
            .BuildServiceProvider();
    }

    private static async Task<int> RunHandlersOnce(IServiceProvider root)
    {
        await using var scope = root.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var worked = await services.GetRequiredService<SiteSeedHandler>().HandleBatch(default);
        worked += await services.GetRequiredService<CrawlBatchHandler>().HandleBatch(default);
        await services.GetRequiredService<JobCompletionHandler>().HandleBatch(default);
        return worked;
    }

    private async Task<CrawlView> RunUntilDone(ServiceProvider provider, Guid token)
    {
        var deadline = DateTime.UtcNow.AddSeconds(90);
        while (DateTime.UtcNow < deadline)
        {
            var worked = await RunHandlersOnce(provider);
            await using var scope = provider.CreateAsyncScope();
            var view = await scope.ServiceProvider.GetRequiredService<CrawlService>().Status(token, TimeSpan.Zero, default);
            if (view!.Job.Status.IsDone())
            {
                return view;
            }

            _time.Advance(worked > 0 ? TimeSpan.FromMilliseconds(1100) : TimeSpan.FromMinutes(5));
        }

        throw new TimeoutException("The crawl did not finish within 90 seconds.");
    }

    private async Task<CrawlJob> Start(ServiceProvider provider, CrawlRequest request)
    {
        var scope = CrawlScopes.Parse(request.Scope)!.Value;
        var maxPages = request.MaxPages ?? 1;
        var maxDepth = request.MaxDepth ?? 0;
        var spec = new CrawlRequestSpec(
            request.ConversationId!, request.Url!, scope, maxPages, maxDepth, CrawlRequestValidator.KeyOf(request.ConversationId!, request.Url!), "hash");
        var job = CrawlJob.Create(spec, "owner", _time.GetUtcNow(), TimeSpan.FromDays(7));
        return await provider.GetRequiredService<ICrawlJobRepository>().InsertOrGet(job, default);
    }

    private static async Task<List<StoredPage>> AllContent(ServiceProvider provider, Guid token)
    {
        await using var scope = provider.CreateAsyncScope();
        var service = scope.ServiceProvider.GetRequiredService<CrawlService>();
        var pages = new List<StoredPage>();
        string? cursor = null;
        do
        {
            var page = await service.Content(new ContentRequest(token, cursor, 7, null, null), default);
            pages.AddRange(page!.Pages);
            cursor = page.NextCursor;
        }
        while (cursor is not null);

        return pages;
    }

    [Fact]
    public async Task CrawlingTheStubSiteGivesCleanMarkdownAndKeepsThePoliteRules()
    {
        await using var site = await StubSite.Start();
        await using var provider = Build();

        var started = await Start(provider, new CrawlRequest("conv-e2e", $"{site.BaseUrl}/", "site", 100, 3));
        var view = await RunUntilDone(provider, started.Token);

        view.Job.Status.Should().Be(CrawlJobStatus.Completed);
        var pages = await AllContent(provider, view.Job.Token);
        pages.Select(page => new Uri(page.Url).PathAndQuery).Should().BeEquivalentTo(StubSite.SuccessfulPaths);
        pages.Single(page => page.Url.EndsWith("/page/7", StringComparison.Ordinal)).Markdown.Should().Contain("# Page 7");
        site.Requested.Should().NotContain("/private/secret");
        site.Requested.Count(path => path == "/boom").Should().Be(OutcomeClassifier.MaxFailures);
        view.Progress.ExcludedBy.Should().ContainKey("robots");
        view.Progress.Failed.Should().Be(1);
        await AssertFetchesToTheHostAreAtLeastOneSecondApart();
    }

    [Fact]
    public async Task APageCrawlFetchesOnlyThatPageAndAReplayReturnsTheSameCrawl()
    {
        await using var site = await StubSite.Start();
        await using var provider = Build();
        var request = new CrawlRequest("conv-page", $"{site.BaseUrl}/about", "page", null, null);

        var started = await Start(provider, request);
        var replayed = await Start(provider, request);
        var view = await RunUntilDone(provider, started.Token);

        replayed.Token.Should().Be(started.Token);
        view.Job.Status.Should().Be(CrawlJobStatus.Completed);
        var pages = await AllContent(provider, view.Job.Token);
        pages.Should().ContainSingle().Which.Markdown.Should().Contain("About us.");
        site.Requested.Should().NotContain("/");
    }

    [Fact]
    public async Task APageThatRobotsDisallowFailsWithAReason()
    {
        await using var site = await StubSite.Start();
        await using var provider = Build();

        var started = await Start(provider, new CrawlRequest("conv-robots", $"{site.BaseUrl}/private/secret", "page", null, null));
        var view = await RunUntilDone(provider, started.Token);

        view.Job.Status.Should().Be(CrawlJobStatus.Failed);
        view.Error.Should().Contain("robots.txt");
    }

    private async Task AssertFetchesToTheHostAreAtLeastOneSecondApart()
    {
        var times = await PostgresTestData.Rows<DateTime>(
            postgres.DataSource, """SELECT "LastCrawlAt" FROM "DiscoveredUrls" WHERE "LastCrawlAt" IS NOT NULL ORDER BY "LastCrawlAt" """);

        times.Zip(times.Skip(1), (earlier, later) => later - earlier).Should().OnlyContain(gap => gap >= TimeSpan.FromSeconds(1));
    }
}
