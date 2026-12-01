using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000031, "Add the crawl mode, the public token and the sitemap seeding state to CrawlJobs")]
public class AddCrawlModes : Migration
{
    private const string Table = TableNames.Database.CrawlJobs;
    private const string TokenIndex = "UX_CrawlJobs_Token";

    public override void Up()
    {
        Alter.Table(Table)
            .AddColumn("Mode").AsString(16).NotNullable().WithDefaultValue("Spider")
            .AddColumn("FollowExternalLinks").AsBoolean().NotNullable().WithDefaultValue(false)
            .AddColumn("Token").AsGuid().NotNullable().WithDefaultValue(RawSql.Insert("gen_random_uuid()"))
            .AddColumn("SitemapSeededAt").AsDateTimeOffset().Nullable()
            .AddColumn("SitemapUrlCount").AsInt32().Nullable();

        Create.Index(TokenIndex).OnTable(Table).OnColumn("Token").Ascending().WithOptions().Unique();
    }

    public override void Down()
    {
        Delete.Index(TokenIndex).OnTable(Table);
        Delete.Column("Mode").Column("FollowExternalLinks").Column("Token")
            .Column("SitemapSeededAt").Column("SitemapUrlCount").FromTable(Table);
    }
}
