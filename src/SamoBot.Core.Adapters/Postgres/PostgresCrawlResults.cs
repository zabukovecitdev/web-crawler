using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters.Postgres;

public sealed class PostgresCrawlResults(NpgsqlDataSource dataSource) : ICrawlResults
{
    private const string NotFailures = "('robots', 'blocked-address', 'redirect', 'redirect-rejected')";

    private const string Excluded = "('robots', 'blocked-address', 'redirect-rejected')";

    private const string PageColumns = """
        p."Id", p."Url", p."CanonicalUrl", p."Title", p."Description", p."Language", p."StatusCode", p."FetchedAt",
        p."ContentHash", p."Truncated", p."Markdown"
        """;

    private const string ProgressSql = $"""
        SELECT count(*)::int AS "Discovered",
               (count(*) FILTER (WHERE u."Status" IN ('Idle', 'InFlight')))::int AS "Queued",
               (count(*) FILTER (WHERE u."LastCrawlAt" IS NOT NULL))::int AS "Fetched",
               (SELECT count(*) FROM "{TableNames.Pages}" p WHERE p."CrawlJobId" = @JobId)::int AS "Pages",
               (count(*) FILTER (WHERE u."Status" = 'Disabled' AND u."FailReason" NOT IN {NotFailures}))::int AS "Failed"
        FROM "{TableNames.DiscoveredUrls}" u WHERE u."CrawlJobId" = @JobId;

        SELECT COALESCE(u."SkipReason", u."FailReason") AS "Reason", count(*)::int AS "Count"
        FROM "{TableNames.DiscoveredUrls}" u
        WHERE u."CrawlJobId" = @JobId AND (u."SkipReason" IS NOT NULL OR (u."Status" = 'Disabled' AND u."FailReason" IN {Excluded}))
        GROUP BY 1 ORDER BY 1;

        SELECT COALESCE(u."SkipReason", u."FailReason") AS "Reason", u."LastStatusCode" AS "StatusCode"
        FROM "{TableNames.DiscoveredUrls}" u
        WHERE u."CrawlJobId" = @JobId
          AND (u."SkipReason" IS NOT NULL OR (u."FailReason" IS NOT NULL AND u."FailReason" <> 'redirect'))
        ORDER BY u."StatusUpdatedAt" DESC NULLS LAST, u."Id" DESC
        LIMIT 1;
        """;

    private const string PagesSql = $"""
        SELECT {PageColumns} FROM "{TableNames.Pages}" p
        WHERE p."CrawlJobId" = @JobId AND p."Id" > @AfterId ORDER BY p."Id" LIMIT @Limit
        """;

    private const string PageSql = $"""
        SELECT {PageColumns} FROM "{TableNames.Pages}" p
        WHERE p."CrawlJobId" = @JobId AND (p."NormalizedUrl" = @Url OR p."Url" = @Url OR p."CanonicalUrl" = @Url)
        ORDER BY (p."NormalizedUrl" = @Url) DESC, p."Id" LIMIT 1
        """;

    public async Task<CrawlProgress> Progress(int jobId, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var reader = await connection.QueryMultipleAsync(new CommandDefinition(ProgressSql, new { JobId = jobId }, cancellationToken: ct));
        var counts = await reader.ReadSingleAsync<CrawlProgress>();
        var excluded = (await reader.ReadAsync<ReasonCount>()).ToDictionary(row => row.Reason, row => row.Count, StringComparer.Ordinal);
        var last = await reader.ReadSingleOrDefaultAsync<LastReason>();
        return counts with { ExcludedBy = excluded, LastReason = last?.Reason, LastStatusCode = last?.StatusCode };
    }

    public async Task<IReadOnlyList<StoredPage>> Pages(int jobId, long afterId, int limit, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { JobId = jobId, AfterId = afterId, Limit = limit };
        var rows = await connection.QueryAsync<StoredPage>(new CommandDefinition(PagesSql, parameters, cancellationToken: ct));
        return rows.ToList();
    }

    public async Task<StoredPage?> Page(int jobId, string normalizedUrl, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { JobId = jobId, Url = normalizedUrl };
        return await connection.QuerySingleOrDefaultAsync<StoredPage>(new CommandDefinition(PageSql, parameters, cancellationToken: ct));
    }

    private sealed record ReasonCount(string Reason, int Count);

    private sealed record LastReason(string Reason, int? StatusCode);
}
