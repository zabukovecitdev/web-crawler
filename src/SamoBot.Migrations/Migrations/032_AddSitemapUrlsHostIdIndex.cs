using FluentMigrator;
using SamoBot.Migrations.Constants;

namespace SamoBot.Migrations.Migrations;

[Migration(20240101000032, TransactionBehavior.None, "Add the SitemapUrls (Host, Id) index concurrently")]
public class AddSitemapUrlsHostIdIndex : Migration
{
    private const string IndexName = "IX_SitemapUrls_Host_Id";

    public override void Up() => Execute.Sql(
        $"""CREATE INDEX CONCURRENTLY IF NOT EXISTS "{IndexName}" ON "{TableNames.Database.SitemapUrls}" ("Host", "Id")""");

    public override void Down() => Execute.Sql($"""DROP INDEX CONCURRENTLY IF EXISTS "{IndexName}" """);
}
