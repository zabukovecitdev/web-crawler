using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresCrawlResultsTests(PostgresFixture postgres) : IAsyncLifetime
{
    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    private PostgresCrawlResults Results() => new(postgres.DataSource);

    private Task<int> SetUrl(int id, string status, string? failReason = null, string? skipReason = null, bool crawled = false) =>
        PostgresTestData.Scalar<int>(
            postgres.DataSource,
            """
            UPDATE "DiscoveredUrls" SET "Status" = @status, "FailReason" = @failReason, "SkipReason" = @skipReason,
                "LastCrawlAt" = CASE WHEN @crawled THEN @now END, "StatusUpdatedAt" = @now
            WHERE "Id" = @id RETURNING 1
            """,
            new { id, status, failReason, skipReason, crawled, now = _time.GetUtcNow() });

    [Fact]
    public async Task ProgressCountsQueuedFetchedFailedAndExcludedUrls()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        var queued = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/q");
        var done = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/d");
        var robots = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/r");
        var noindex = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/n");
        var missing = await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/m");
        await SetUrl(done, "Done", crawled: true);
        await SetUrl(robots, "Disabled", failReason: "robots");
        await SetUrl(noindex, "Done", skipReason: "noindex", crawled: true);
        _time.Advance(TimeSpan.FromSeconds(1));
        await SetUrl(missing, "Disabled", failReason: "http-404");

        var progress = await Results().Progress(job, default);

        progress.Should().BeEquivalentTo(new CrawlProgress
        {
            Discovered = 5,
            Queued = 1,
            Fetched = 2,
            Pages = 0,
            Failed = 1,
            ExcludedBy = new Dictionary<string, int> { ["noindex"] = 1, ["robots"] = 1 },
            LastReason = "http-404"
        });
        queued.Should().BePositive();
    }

    [Fact]
    public async Task PagesAreReadInOrderAfterTheCursorAndOneByUrl()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        foreach (var path in new[] { "1", "2", "3" })
        {
            var url = await PostgresTestData.InsertUrl(postgres.DataSource, job, $"https://a.example/{path}");
            await PostgresTestData.Scalar<int>(
                postgres.DataSource,
                """
                INSERT INTO "Pages" ("CrawlJobId", "DiscoveredUrlId", "Url", "NormalizedUrl", "Title", "StatusCode", "Markdown", "ContentHash", "FetchedAt")
                SELECT "CrawlJobId", "Id", "Url", "NormalizedUrl", @title, 200, @markdown, repeat('a', 64), @now FROM "DiscoveredUrls" WHERE "Id" = @url
                RETURNING 1
                """,
                new { url, title = $"Page {path}", markdown = $"# Page {path}", now = TestData.Now });
        }

        var first = await Results().Pages(job, 0, 2, default);
        var rest = await Results().Pages(job, first[^1].Id, 2, default);
        var one = await Results().Page(job, "https://a.example/2", default);

        first.Select(page => page.Title).Should().Equal("Page 1", "Page 2");
        rest.Select(page => page.Markdown).Should().Equal("# Page 3");
        one!.Title.Should().Be("Page 2");
        (await Results().Page(job, "https://a.example/none", default)).Should().BeNull();
    }
}
