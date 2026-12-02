using FluentAssertions;
using Npgsql;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public sealed class AddSitemapSeedProgressMigrationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const long Before = 20240101000032;
    private const long After = 20240101000033;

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
    public async Task UpGivesEveryJobNoLeaseAndACursorAtTheStart()
    {
        var id = await PostgresTestData.InsertJob(Db);

        _scratch.MigrateUp(After);

        var row = await PostgresTestData.Row(Db, """SELECT "SitemapSeedLeaseUntil", "SitemapSeedCursor" FROM "CrawlJobs" WHERE "Id" = @id""", new { id });
        ((object?)row.SitemapSeedLeaseUntil).Should().BeNull();
        ((long)row.SitemapSeedCursor).Should().Be(0);
    }

    [Fact]
    public async Task DownRemovesTheLeaseAndTheCursor()
    {
        _scratch.MigrateUp(After);

        _scratch.MigrateDown(Before);

        (await HasColumn("SitemapSeedLeaseUntil")).Should().BeFalse();
        (await HasColumn("SitemapSeedCursor")).Should().BeFalse();
    }
}
