using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000032, "Add the sitemap seeding and redirect scope settings to CrawlJobs and backfill them from the mode")]
public class AddCrawlSettings : Migration
{
    private const string Table = TableNames.Database.CrawlJobs;

    public const string BackfillSql = $"""
        UPDATE "{Table}"
        SET "SeedFromSitemap" = ("Mode" = 'Site'),
            "RedirectScope" = CASE "Mode" WHEN 'Page' THEN 'AnyHost' WHEN 'Site' THEN 'WwwVariant' ELSE 'SameHost' END
        """;

    public override void Up()
    {
        Alter.Table(Table)
            .AddColumn("SeedFromSitemap").AsBoolean().NotNullable().WithDefaultValue(false)
            .AddColumn("RedirectScope").AsString(16).NotNullable().WithDefaultValue("SameHost");

        Execute.Sql(BackfillSql);
    }

    public override void Down() =>
        Delete.Column("SeedFromSitemap").Column("RedirectScope").FromTable(Table);
}
