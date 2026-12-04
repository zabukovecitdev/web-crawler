using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000031, "Add the crawl mode, the settings, the public token and the sitemap seeding progress per host, and the seed and redirect hops to DiscoveredUrls")]
public class AddCrawlModes : Migration
{
    private const string Jobs = TableNames.Database.CrawlJobs;
    private const string Urls = TableNames.Database.DiscoveredUrls;
    private const string SeedHosts = TableNames.Database.JobSeedHosts;
    private const string TokenIndex = "UX_CrawlJobs_Token";

    public const string LockTimeoutSql = "SET LOCAL lock_timeout = '10s'";

    public const string DefaultSettings =
        """{"maxDepth":null,"maxUrls":null,"maxRedirects":5,"followExternalLinks":false,"seedFromSitemap":false,"redirectScope":"SameHost","result":"Progress"}""";

    public const string BackfillSettingsSql = $$"""
        UPDATE "{{Jobs}}"
        SET "Settings" = '{{DefaultSettings}}'::jsonb || jsonb_build_object('maxDepth', "MaxDepth", 'maxUrls', "MaxUrls")
        """;

    public override void Up()
    {
        Execute.Sql(LockTimeoutSql);

        Alter.Table(Jobs)
            .AddColumn("Mode").AsString(64).NotNullable().WithDefaultValue("custom")
            .AddColumn("Settings").AsCustom("jsonb").NotNullable().WithDefaultValue(RawSql.Insert($"'{DefaultSettings}'::jsonb"))
            .AddColumn("Token").AsGuid().NotNullable().WithDefaultValue(RawSql.Insert("gen_random_uuid()"));

        Execute.Sql(BackfillSettingsSql);
        Delete.Column("MaxDepth").Column("MaxUrls").FromTable(Jobs);
        Create.Index(TokenIndex).OnTable(Jobs).OnColumn("Token").Ascending().WithOptions().Unique();

        Alter.Table(Urls)
            .AddColumn("IsSeed").AsBoolean().NotNullable().WithDefaultValue(false)
            .AddColumn("RedirectHops").AsInt32().NotNullable().WithDefaultValue(0);

        CreateSeedHosts();
    }

    private void CreateSeedHosts()
    {
        Create.Table(SeedHosts)
            .WithColumn("JobId").AsInt32().NotNullable()
            .WithColumn("Host").AsString(2048).NotNullable()
            .WithColumn("Cursor").AsInt64().NotNullable().WithDefaultValue(0)
            .WithColumn("Inserted").AsInt32().NotNullable().WithDefaultValue(0)
            .WithColumn("SeededAt").AsDateTimeOffset().Nullable();

        Create.PrimaryKey("PK_JobSeedHosts").OnTable(SeedHosts).Columns("JobId", "Host");
        Create.ForeignKey("FK_JobSeedHosts_CrawlJobs")
            .FromTable(SeedHosts).ForeignColumn("JobId")
            .ToTable(Jobs).PrimaryColumn("Id")
            .OnDelete(System.Data.Rule.Cascade);
    }

    public override void Down() =>
        throw new NotSupportedException(
            "Migration 031 gave every crawl job a token that clients hold, and moved its limits into Settings. Restore a database backup taken before it to go back.");
}
