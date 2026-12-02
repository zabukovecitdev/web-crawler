using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000032, "Add the sitemap seeding and redirect scope settings to CrawlJobs, backfill them from the mode and name modes in lower case")]
public class AddCrawlSettings : Migration
{
    private const string Table = TableNames.Database.CrawlJobs;

    public const string BackfillSql = $"""
        UPDATE "{Table}"
        SET "SeedFromSitemap" = ("Mode" = 'Site'),
            "RedirectScope" = CASE "Mode" WHEN 'Page' THEN 'AnyHost' WHEN 'Site' THEN 'WwwVariant' ELSE 'SameHost' END,
            "Mode" = CASE WHEN "Mode" = 'Spider' AND NOT "FollowExternalLinks" THEN 'custom' ELSE lower("Mode") END
        """;

    public const string RestoreModeSql = $"""
        UPDATE "{Table}"
        SET "Mode" = CASE "Mode" WHEN 'page' THEN 'Page' WHEN 'site' THEN 'Site' ELSE 'Spider' END
        """;

    public const string DefaultModeSql = $"""ALTER TABLE "{Table}" ALTER COLUMN "Mode" SET DEFAULT 'custom'""";

    public const string RestoreDefaultModeSql = $"""ALTER TABLE "{Table}" ALTER COLUMN "Mode" SET DEFAULT 'Spider'""";

    public override void Up()
    {
        Alter.Table(Table)
            .AddColumn("SeedFromSitemap").AsBoolean().NotNullable().WithDefaultValue(false)
            .AddColumn("RedirectScope").AsString(16).NotNullable().WithDefaultValue("SameHost");

        Execute.Sql(BackfillSql);
        Execute.Sql(DefaultModeSql);
    }

    public override void Down()
    {
        Execute.Sql(RestoreModeSql);
        Execute.Sql(RestoreDefaultModeSql);
        Delete.Column("SeedFromSitemap").Column("RedirectScope").FromTable(Table);
    }
}
