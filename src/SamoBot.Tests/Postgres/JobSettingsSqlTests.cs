using FluentAssertions;
using SamoBot.Adapters.Postgres;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class JobSettingsSqlTests(PostgresFixture postgres)
{
    private Task<T> ReadFromEmptySettings<T>(string expression) =>
        PostgresTestData.Scalar<T>(postgres.DataSource, $$"""SELECT {{expression}} FROM (SELECT '{}'::jsonb AS "Settings") j""");

    [Fact]
    public async Task ASettingMissingFromTheJsonReadsAsTheDefaultOfCrawlSettings()
    {
        var defaults = new CrawlSettings();

        (await ReadFromEmptySettings<int?>(JobSettingsSql.MaxUrls)).Should().Be(defaults.MaxUrls);
        (await ReadFromEmptySettings<bool>(JobSettingsSql.FollowExternalLinks)).Should().Be(defaults.FollowExternalLinks);
        (await ReadFromEmptySettings<bool>(JobSettingsSql.SeedFromSitemap)).Should().Be(defaults.SeedFromSitemap);
    }
}
