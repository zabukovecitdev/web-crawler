using System.Text.Json;
using Dapper;
using Npgsql;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;

namespace SamoBot.Adapters.Postgres;

internal static class NewUrlInserter
{
    private const string InsertSql = $"""
        WITH job AS (
            SELECT j."UseJsRendering", j."AllowedHosts"::jsonb AS allowed,
                   {JobSettingsSql.FollowExternalLinks} AS follow_external, COALESCE({JobSettingsSql.MaxUrls}, 2147483647) AS max_urls
            FROM "{TableNames.CrawlJobs}" j WHERE j."Id" = @JobId
        ),
        incoming AS (
            SELECT item->>'url' AS url, item->>'normalizedUrl' AS normalized,
                   item->>'host' AS host, (item->>'depth')::int AS depth,
                   (item->>'redirectHops')::int AS redirect_hops, (item->>'isSeed')::boolean AS is_seed, ord
            FROM jsonb_array_elements(@Links::jsonb) WITH ORDINALITY AS e(item, ord)
        ),
        fresh AS (
            SELECT DISTINCT ON (i.normalized) i.*
            FROM incoming i, job
            WHERE (jsonb_exists(job.allowed, i.host) OR job.follow_external)
              AND NOT EXISTS (SELECT 1 FROM "{TableNames.DiscoveredUrls}" d
                              WHERE d."CrawlJobId" = @JobId AND d."NormalizedUrl" = i.normalized)
            ORDER BY i.normalized, i.ord
        ),
        numbered AS (
            SELECT f.*, row_number() OVER (ORDER BY f.ord) AS rn FROM fresh f
        ),
        inserted AS (
            INSERT INTO "{TableNames.DiscoveredUrls}"
                ("Host", "Url", "NormalizedUrl", "Status", "NextCrawlAt", "CrawlJobId", "Depth", "RedirectHops", "IsSeed", "UseJsRendering")
            SELECT n.host, n.url, n.normalized, 'Idle', @Now, @JobId, n.depth, n.redirect_hops, n.is_seed, job."UseJsRendering"
            FROM numbered n, job
            WHERE n.rn <= GREATEST(job.max_urls - (SELECT count(*) FROM "{TableNames.DiscoveredUrls}" WHERE "CrawlJobId" = @JobId), 0)
            ORDER BY n.ord
            ON CONFLICT ("CrawlJobId", "NormalizedUrl") DO NOTHING
            RETURNING "Host"
        ),
        added AS (
            INSERT INTO "{TableNames.Hosts}" ("Host", "NextAllowedAt") SELECT DISTINCT "Host", @Now FROM inserted ON CONFLICT DO NOTHING
        )
        SELECT count(*)::int FROM inserted
        """;

    public static async Task<int> Insert(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int crawlJobId,
        IReadOnlyList<NewUrl> urls,
        DateTimeOffset now,
        CancellationToken ct)
    {
        if (urls.Count == 0)
        {
            return 0;
        }

        await JobLock.Take(connection, transaction, crawlJobId, ct);
        var parameters = new { JobId = crawlJobId, Links = JsonSerializer.Serialize(urls, JsonDefaults.Options), Now = now };
        return await connection.ExecuteScalarAsync<int>(new CommandDefinition(InsertSql, parameters, transaction, cancellationToken: ct));
    }
}
