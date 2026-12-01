using FluentAssertions;
using Npgsql;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public sealed class AddCrawlModesMigrationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const long Before = 20240101000030;
    private const long After = 20240101000031;

    private sealed record JobRow(string Mode, bool FollowExternalLinks, Guid Token);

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

    [Fact]
    public async Task UpMakesOldJobsSpiderJobsThatStayOnTheirHostsWithEachItsOwnToken()
    {
        var first = await PostgresTestData.InsertJob(Db);
        var second = await PostgresTestData.InsertJob(Db);

        _scratch.MigrateUp(After);

        var rows = await PostgresTestData.Rows<JobRow>(Db,
            """SELECT "Mode", "FollowExternalLinks", "Token" FROM "CrawlJobs" WHERE "Id" = ANY(@ids) ORDER BY "Id" """,
            new { ids = new[] { first, second } });
        rows.Should().OnlyContain(row => row.Mode == "Spider" && !row.FollowExternalLinks && row.Token != Guid.Empty);
        rows.Select(row => row.Token).Distinct().Should().HaveCount(2);
    }

    [Fact]
    public async Task UpGivesANewJobATokenAndLeavesTheSitemapSeedingEmpty()
    {
        _scratch.MigrateUp(After);

        var id = await PostgresTestData.InsertJob(Db);

        var row = await PostgresTestData.Row(Db, """SELECT "Token", "SitemapSeededAt", "SitemapUrlCount" FROM "CrawlJobs" WHERE "Id" = @id""", new { id });
        ((Guid)row.Token).Should().NotBe(Guid.Empty);
        ((object?)row.SitemapSeededAt).Should().BeNull();
        ((object?)row.SitemapUrlCount).Should().BeNull();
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
    public async Task DownRemovesTheNewColumns()
    {
        _scratch.MigrateUp(After);

        _scratch.MigrateDown(Before);

        (await HasColumn("Mode")).Should().BeFalse();
        (await HasColumn("FollowExternalLinks")).Should().BeFalse();
        (await HasColumn("Token")).Should().BeFalse();
        (await HasColumn("SitemapSeededAt")).Should().BeFalse();
        (await HasColumn("SitemapUrlCount")).Should().BeFalse();
    }
}
