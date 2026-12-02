namespace SamoBot.Adapters.Postgres;

internal static class SeedSql
{
    public const string AllowedHostsSeeded = $"""
        NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements_text(j."AllowedHosts"::jsonb) AS h(host)
            WHERE NOT EXISTS (
                SELECT 1 FROM "{TableNames.JobSeedHosts}" s
                WHERE s."JobId" = j."Id" AND s."Host" = h.host AND s."SeededAt" IS NOT NULL))
        """;

    public const string SeededAt = $"""
        CASE WHEN {JobSettingsSql.SeedFromSitemap} AND {AllowedHostsSeeded}
             THEN (SELECT max(s."SeededAt") FROM "{TableNames.JobSeedHosts}" s WHERE s."JobId" = j."Id") END
        """;

    public const string UrlCount = $"""(SELECT sum(s."Inserted")::int FROM "{TableNames.JobSeedHosts}" s WHERE s."JobId" = j."Id")""";

    public const string RequestOnConflict = """
        ON CONFLICT ("Host") DO UPDATE
        SET "RequestedAt" = EXCLUDED."RequestedAt", "CompletedAt" = NULL, "Attempts" = 0
        WHERE r."CompletedAt" < @FreshAfter
        """;
}
