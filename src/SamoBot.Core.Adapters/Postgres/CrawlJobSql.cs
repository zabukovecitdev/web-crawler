namespace SamoBot.Core.Adapters.Postgres;

internal static class CrawlJobSql
{
    public const string Columns = """
        j."Id", j."Token", j."Owner", j."ConversationId", COALESCE(j."IdempotencyKey", '') AS "IdempotencyKey", j."RequestHash",
        j."Url", j."Scope", j."MaxPages", j."MaxDepth", j."Settings", j."AllowedHosts", j."SitemapUrlCount",
        j."CreatedAt", j."ExpiresAt", j."Status", j."Error", j."UpdatedAt", j."StartedAt", j."CompletedAt"
        """;
}
