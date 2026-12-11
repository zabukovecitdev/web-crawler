using FluentAssertions;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresSmallAdapterTests(PostgresFixture postgres) : IAsyncLifetime
{
    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task RobotsStoreSavesReplacesAndReadsRulesAndSetsTheHostDelay()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource);
        await PostgresTestData.InsertUrl(postgres.DataSource, job, "https://a.example/");
        var store = new PostgresRobotsStore(postgres.DataSource);

        await store.Save(new RobotsRules("a.example", "User-agent: *\nDisallow: /x\n", TestData.Now, TestData.Now.AddDays(1)), default);
        await store.Save(new RobotsRules("a.example", "User-agent: *\nCrawl-delay: 3\n", TestData.Now, TestData.Now.AddDays(2)), default);

        var rules = await store.Find("a.example", default);
        rules!.CrawlDelay.Should().Be(TimeSpan.FromSeconds(3));
        rules.ExpiresAt.Should().Be(TestData.Now.AddDays(2));
        (await store.Find("missing.example", default)).Should().BeNull();
        var delay = await PostgresTestData.Scalar<int>(postgres.DataSource, """SELECT "CrawlDelayMs" FROM "Hosts" WHERE "Host" = 'a.example'""");
        delay.Should().Be(3000);
    }
}
