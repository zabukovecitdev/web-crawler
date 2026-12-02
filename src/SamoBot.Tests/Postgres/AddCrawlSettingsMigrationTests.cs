using FluentAssertions;
using Npgsql;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public sealed class AddCrawlSettingsMigrationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const long Before = 20240101000031;
    private const long After = 20240101000032;

    private sealed record SettingsRow(string Mode, bool SeedFromSitemap, string RedirectScope);

    private ScratchDatabase _scratch = null!;

    private NpgsqlDataSource Db => _scratch.Data;

    public async Task InitializeAsync()
    {
        _scratch = await ScratchDatabase.Create(postgres);
        _scratch.MigrateUp(Before);
    }

    public async Task DisposeAsync() => await _scratch.DisposeAsync();

    private Task<bool> HasColumn(string name) =>
        PostgresTestData.Scalar<bool>(Db,
            """SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'CrawlJobs' AND column_name = @name)""",
            new { name });

    private Task<int> InsertWithMode(string mode, bool followExternalLinks = false) => PostgresTestData.Scalar<int>(Db,
        """
        INSERT INTO "CrawlJobs" ("Status", "SeedUrls", "AllowedHosts", "Mode", "FollowExternalLinks")
        VALUES ('Running', '[]', '[]', @mode, @followExternalLinks) RETURNING "Id"
        """,
        new { mode, followExternalLinks });

    private Task<IReadOnlyList<SettingsRow>> Settings(params int[] ids) => PostgresTestData.Rows<SettingsRow>(Db,
        """SELECT "Mode", "SeedFromSitemap", "RedirectScope" FROM "CrawlJobs" WHERE "Id" = ANY(@ids) ORDER BY "Id" """,
        new { ids });

    [Fact]
    public async Task UpBackfillsTheSettingsOfEachModeFromTheModeName()
    {
        var page = await InsertWithMode("Page");
        var site = await InsertWithMode("Site");
        var spider = await InsertWithMode("Spider", followExternalLinks: true);

        _scratch.MigrateUp(After);

        (await Settings(page, site, spider)).Should().Equal(
            new SettingsRow("page", false, "AnyHost"),
            new SettingsRow("site", true, "WwwVariant"),
            new SettingsRow("spider", false, "SameHost"));
    }

    [Fact]
    public async Task UpLabelsTheJobsThatExistedBeforeCrawlModesAsCustom()
    {
        var legacy = await InsertWithMode("Spider");

        _scratch.MigrateUp(After);

        (await Settings(legacy)).Should().Equal(new SettingsRow("custom", false, "SameHost"));
    }

    [Fact]
    public async Task UpGivesANewJobTheCustomModeAndTheStayOnTheHostDefaults()
    {
        _scratch.MigrateUp(After);

        var id = await PostgresTestData.InsertJob(Db);

        (await Settings(id)).Should().Equal(new SettingsRow("custom", false, "SameHost"));
    }

    [Fact]
    public async Task DownRemovesTheNewColumnsAndKeepsTheMode()
    {
        _scratch.MigrateUp(After);

        _scratch.MigrateDown(Before);

        (await HasColumn("SeedFromSitemap")).Should().BeFalse();
        (await HasColumn("RedirectScope")).Should().BeFalse();
        (await HasColumn("Mode")).Should().BeTrue();
    }

    [Fact]
    public async Task DownGivesTheModesTheirOldNamesBack()
    {
        var page = await InsertWithMode("Page");
        var site = await InsertWithMode("Site");
        var spider = await InsertWithMode("Spider", followExternalLinks: true);
        var legacy = await InsertWithMode("Spider");
        _scratch.MigrateUp(After);

        _scratch.MigrateDown(Before);

        var modes = await PostgresTestData.Rows<string>(Db, """SELECT "Mode" FROM "CrawlJobs" WHERE "Id" = ANY(@ids) ORDER BY "Id" """, new { ids = new[] { page, site, spider, legacy } });
        modes.Should().Equal("Page", "Site", "Spider", "Spider");
        (await PostgresTestData.Scalar<string>(Db, """INSERT INTO "CrawlJobs" ("Status", "SeedUrls", "AllowedHosts") VALUES ('Running', '[]', '[]') RETURNING "Mode" """))
            .Should().Be("Spider");
    }
}
