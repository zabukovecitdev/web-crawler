using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000033, "Add the lease and the cursor that let the sitemap seeding of a job resume without holding its row")]
public class AddSitemapSeedProgress : Migration
{
    private const string Table = TableNames.Database.CrawlJobs;

    public override void Up() =>
        Alter.Table(Table)
            .AddColumn("SitemapSeedLeaseUntil").AsDateTimeOffset().Nullable()
            .AddColumn("SitemapSeedCursor").AsInt64().NotNullable().WithDefaultValue(0);

    public override void Down() =>
        Delete.Column("SitemapSeedLeaseUntil").Column("SitemapSeedCursor").FromTable(Table);
}
