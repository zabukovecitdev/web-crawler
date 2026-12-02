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

    private Task<int> InsertWithMode(string mode) => PostgresTestData.Scalar<int>(Db,
        """INSERT INTO "CrawlJobs" ("Status", "SeedUrls", "AllowedHosts", "Mode") VALUES ('Running', '[]', '[]', @mode) RETURNING "Id" """,
        new { mode });

    [Fact]
    public async Task UpBackfillsTheSettingsOfEachModeFromTheModeName()
    {
        var page = await InsertWithMode("Page");
        var site = await InsertWithMode("Site");
        var spider = await InsertWithMode("Spider");

        _scratch.MigrateUp(After);

        var rows = await PostgresTestData.Rows<SettingsRow>(Db,
            """SELECT "Mode", "SeedFromSitemap", "RedirectScope" FROM "CrawlJobs" WHERE "Id" = ANY(@ids) ORDER BY "Id" """,
            new { ids = new[] { page, site, spider } });
        rows.Should().Equal(
            new SettingsRow("Page", false, "AnyHost"),
            new SettingsRow("Site", true, "WwwVariant"),
            new SettingsRow("Spider", false, "SameHost"));
    }

    [Fact]
    public async Task UpGivesANewJobTheStayOnTheHostDefaults()
    {
        _scratch.MigrateUp(After);

        var id = await PostgresTestData.InsertJob(Db);

        var row = await PostgresTestData.Row(Db, """SELECT "SeedFromSitemap", "RedirectScope" FROM "CrawlJobs" WHERE "Id" = @id""", new { id });
        ((bool)row.SeedFromSitemap, (string)row.RedirectScope).Should().Be((false, "SameHost"));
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
}
