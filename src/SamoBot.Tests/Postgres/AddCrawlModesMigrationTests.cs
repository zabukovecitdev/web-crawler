using System.Text.Json;
using FluentAssertions;
using Npgsql;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public sealed class AddCrawlModesMigrationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const long Before = 20240101000030;
    private const long After = 20240101000031;

    private sealed record ModeToken(string Mode, Guid Token);

    private ScratchDatabase _scratch = null!;

    private NpgsqlDataSource Db => _scratch.Data;

    public async Task InitializeAsync()
    {
        _scratch = await ScratchDatabase.Create(postgres);
        _scratch.MigrateUp(Before);
    }

    public async Task DisposeAsync() => await _scratch.DisposeAsync();

    private Task<bool> HasColumn(string table, string name) =>
        PostgresTestData.Scalar<bool>(Db,
            """SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = @table AND column_name = @name)""",
            new { table, name });

    private async Task<CrawlSettings> SettingsOf(int id)
    {
        var json = await PostgresTestData.Scalar<string>(Db, """SELECT "Settings"::text FROM "CrawlJobs" WHERE "Id" = @id""", new { id });
        return JsonSerializer.Deserialize<CrawlSettings>(json, JsonDefaults.Options)!;
    }

    [Fact]
    public async Task UpMakesOldJobsCustomJobsThatStayOnTheirHostsWithTheirOwnLimitsAndEachItsOwnToken()
    {
        var limited = await PostgresTestData.InsertLegacyJob(Db, 3, 100);
        var unlimited = await PostgresTestData.InsertLegacyJob(Db);

        _scratch.MigrateUp(After);

        (await SettingsOf(limited)).Should().Be(new CrawlSettings { MaxDepth = 3, MaxUrls = 100 });
        (await SettingsOf(unlimited)).Should().Be(new CrawlSettings());
        var rows = await PostgresTestData.Rows<ModeToken>(Db,
            """SELECT "Mode", "Token" FROM "CrawlJobs" WHERE "Id" = ANY(@ids) ORDER BY "Id" """,
            new { ids = new[] { limited, unlimited } });
        rows.Should().OnlyContain(row => row.Mode == "custom" && row.Token != Guid.Empty);
        rows.Select(row => row.Token).Distinct().Should().HaveCount(2);
    }

    [Fact]
    public async Task UpGivesANewJobTheCustomModeTheLegacySettingsAndAToken()
    {
        _scratch.MigrateUp(After);

        var id = await PostgresTestData.InsertJob(Db);

        var row = await PostgresTestData.Row(Db, """SELECT "Mode", "Token" FROM "CrawlJobs" WHERE "Id" = @id""", new { id });
        ((string)row.Mode).Should().Be("custom");
        ((Guid)row.Token).Should().NotBe(Guid.Empty);
        (await SettingsOf(id)).Should().Be(new CrawlSettings());
    }

    [Fact]
    public async Task UpMovesTheLimitsIntoTheSettingsAndDropsTheOldColumns()
    {
        _scratch.MigrateUp(After);

        (await HasColumn("CrawlJobs", "Settings")).Should().BeTrue();
        (await HasColumn("CrawlJobs", "MaxDepth")).Should().BeFalse();
        (await HasColumn("CrawlJobs", "MaxUrls")).Should().BeFalse();
    }

    [Fact]
    public async Task UpWidensTheModeAndKeepsTheSitemapSeedingInOneRowPerHost()
    {
        _scratch.MigrateUp(After);

        var id = await PostgresTestData.InsertJob(Db);

        var length = await PostgresTestData.Scalar<int>(Db,
            """SELECT character_maximum_length FROM information_schema.columns WHERE table_name = 'CrawlJobs' AND column_name = 'Mode'""");
        length.Should().Be(64);
        (await HasColumn("CrawlJobs", "SitemapSeededAt")).Should().BeFalse();
        (await HasColumn("CrawlJobs", "SitemapSeedCursor")).Should().BeFalse();
        var hosts = await PostgresTestData.Scalar<int>(Db, """SELECT count(*)::int FROM "JobSeedHosts" WHERE "JobId" = @id""", new { id });
        hosts.Should().Be(0);
    }

    [Fact]
    public async Task TheSeedHostsOfAJobAreDeletedWithTheJob()
    {
        _scratch.MigrateUp(After);
        var id = await PostgresTestData.InsertJob(Db);
        await PostgresTestData.Scalar<int>(Db, """INSERT INTO "JobSeedHosts" ("JobId", "Host") VALUES (@id, 'a.example') RETURNING 1""", new { id });

        await PostgresTestData.Scalar<int>(Db, """DELETE FROM "CrawlJobs" WHERE "Id" = @id RETURNING 1""", new { id });

        (await PostgresTestData.Scalar<int>(Db, """SELECT count(*)::int FROM "JobSeedHosts" """)).Should().Be(0);
    }

    [Fact]
    public async Task UpMarksNoExistingUrlAsASeedAndCountsNoRedirectHops()
    {
        var job = await PostgresTestData.InsertLegacyJob(Db);
        var url = await PostgresTestData.InsertUrl(Db, job, "https://a.example/");

        _scratch.MigrateUp(After);

        var row = await PostgresTestData.Row(Db, """SELECT "IsSeed", "RedirectHops" FROM "DiscoveredUrls" WHERE "Id" = @url""", new { url });
        ((bool)row.IsSeed, (int)row.RedirectHops).Should().Be((false, 0));
    }

    [Fact]
    public async Task TheTokenIsUnique()
    {
        _scratch.MigrateUp(After);
        var token = Guid.NewGuid();
        const string Insert = """INSERT INTO "CrawlJobs" ("Status", "SeedUrls", "AllowedHosts", "Token") VALUES ('Running', '[]', '[]', @token)""";
        await PostgresTestData.Scalar<int>(Db, Insert + """ RETURNING "Id" """, new { token });

        var again = () => PostgresTestData.Scalar<int>(Db, Insert + """ RETURNING "Id" """, new { token });

        await again.Should().ThrowAsync<PostgresException>();
    }

    [Fact]
    public void DownRefusesBecauseClientsHoldTheTokens()
    {
        _scratch.MigrateUp(After);

        var down = () => _scratch.MigrateDown(Before);

        down.Should().Throw<Exception>().Which.ToString().Should().Contain("backup");
    }
}
