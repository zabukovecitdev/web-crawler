using FluentAssertions;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class PostgresFixtureTests(PostgresFixture postgres)
{
    [Fact]
    public async Task MigrationsCreateTheCleanContentSchema()
    {
        await using var command = postgres.DataSource.CreateCommand(
            """SELECT count(*) FROM information_schema.tables WHERE table_name IN ('CrawlJobs', 'DiscoveredUrls', 'Pages', 'Hosts', 'RobotsTxt') AND table_schema = 'public'""");

        var count = (long)(await command.ExecuteScalarAsync())!;

        count.Should().Be(5);
    }
}
