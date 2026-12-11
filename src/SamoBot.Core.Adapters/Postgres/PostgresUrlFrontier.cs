using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters.Postgres;

public sealed class PostgresUrlFrontier(NpgsqlDataSource dataSource, TimeProvider timeProvider) : IUrlFrontier
{
    private const string ClaimSql = $"""
        WITH due AS (
            SELECT DISTINCT ON (u."Host") u."Id", u."Host", h."CrawlDelayMs", h."AvgResponseMs", h."ConsecutiveFailures"
            FROM "{TableNames.DiscoveredUrls}" u
            JOIN "{TableNames.Hosts}" h ON h."Host" = u."Host"
            JOIN "{TableNames.CrawlJobs}" j ON j."Id" = u."CrawlJobId" AND j."Status" = 'Running'
            WHERE h."NextAllowedAt" <= @Now
              AND ((u."Status" = 'Idle' AND COALESCE(u."NextCrawlAt", @Now) <= @Now)
                OR (u."Status" = 'InFlight' AND u."LeaseUntil" < @Now))
            ORDER BY u."Host", u."Depth", u."Id"
        ),
        locked AS (
            SELECT h."Host" FROM "{TableNames.Hosts}" h
            WHERE h."Host" IN (SELECT "Host" FROM due)
            ORDER BY h."NextAllowedAt"
            LIMIT @BatchSize
            FOR UPDATE OF h SKIP LOCKED
        ),
        picked AS (
            SELECT d."Id", d."Host", d."CrawlDelayMs", d."AvgResponseMs", d."ConsecutiveFailures" FROM due d JOIN locked l ON l."Host" = d."Host"
        ),
        bump AS (
            UPDATE "{TableNames.Hosts}" h
            SET "NextAllowedAt" = @Now + make_interval(secs => @HoldSeconds)
            FROM picked p WHERE p."Host" = h."Host"
        )
        UPDATE "{TableNames.DiscoveredUrls}" u
        SET "Status" = 'InFlight', "LeaseUntil" = @Now + make_interval(secs => @LeaseSeconds), "StatusUpdatedAt" = @Now
        FROM picked p, "{TableNames.CrawlJobs}" j
        WHERE p."Id" = u."Id" AND j."Id" = u."CrawlJobId"
          AND (u."Status" = 'Idle' OR (u."Status" = 'InFlight' AND u."LeaseUntil" < @Now))
        RETURNING u."Id", u."CrawlJobId", u."Host", u."Url", u."NormalizedUrl", u."Depth", u."FailCount",
                  u."IsSeed", u."RedirectHops", p."CrawlDelayMs", p."AvgResponseMs", p."ConsecutiveFailures",
                  j."Settings", j."AllowedHosts"
        """;

    private const string ReleasedWait = """
        CASE WHEN "NextAllowedAt" <= @HeldUntil::timestamptz + make_interval(secs => 0.001)
             THEN @Now + make_interval(secs => @DelaySeconds)
             ELSE GREATEST("NextAllowedAt", @Now + make_interval(secs => @DelaySeconds)) END
        """;

    private const string UpdateHostSql = $"""
        UPDATE "{TableNames.Hosts}"
        SET "NextAllowedAt" = {ReleasedWait},
            "AvgResponseMs" = @AvgResponseMs, "ConsecutiveFailures" = @ConsecutiveFailures, "LastDelayMs" = @DelayMs
        WHERE "Host" = @Host
        """;

    private const string ReleaseHostSql = $"""
        UPDATE "{TableNames.Hosts}" SET "NextAllowedAt" = {ReleasedWait} WHERE "Host" = @Host
        """;

    private const string UpdateUrlSql = $"""
        UPDATE "{TableNames.DiscoveredUrls}"
        SET "Status" = @Status, "NextCrawlAt" = @NextCrawlAt, "FailCount" = @FailCount, "FailReason" = @FailReason,
            "LeaseUntil" = NULL, "StatusUpdatedAt" = @Now,
            "LastCrawlAt" = CASE WHEN @Fetched THEN @Now ELSE "LastCrawlAt" END,
            "LastStatusCode" = COALESCE(@StatusCode, "LastStatusCode"),
            "SkipReason" = @SkipReason
        WHERE "Id" = @UrlId
        """;

    private const string InsertPageSql = $"""
        INSERT INTO "{TableNames.Pages}"
            ("CrawlJobId", "DiscoveredUrlId", "Url", "NormalizedUrl", "CanonicalUrl", "Title", "Description", "Language",
             "StatusCode", "Markdown", "ContentHash", "Truncated", "FetchedAt")
        VALUES (@CrawlJobId, @UrlId, @Url, @NormalizedUrl, @CanonicalUrl, @Title, @Description, @Language,
                @StatusCode, @Markdown, @ContentHash, @Truncated, @Now)
        ON CONFLICT ("DiscoveredUrlId") DO UPDATE SET
            "Markdown" = EXCLUDED."Markdown", "ContentHash" = EXCLUDED."ContentHash", "Title" = EXCLUDED."Title",
            "Description" = EXCLUDED."Description", "Language" = EXCLUDED."Language", "CanonicalUrl" = EXCLUDED."CanonicalUrl",
            "StatusCode" = EXCLUDED."StatusCode", "Truncated" = EXCLUDED."Truncated", "FetchedAt" = EXCLUDED."FetchedAt"
        """;

    private const string AllowHostSql = $"""
        UPDATE "{TableNames.CrawlJobs}" j
        SET "AllowedHosts" = (j."AllowedHosts"::jsonb || to_jsonb(@Host::text))::text
        WHERE j."Id" = @JobId AND NOT jsonb_exists(j."AllowedHosts"::jsonb, @Host)
        """;

    static PostgresUrlFrontier() => DapperTypeHandlers.Register();

    public async Task<IReadOnlyList<ClaimedUrl>> Claim(int batchSize, TimeSpan lease, TimeSpan hold, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var now = timeProvider.GetUtcNow();
        var parameters = new { Now = now, BatchSize = batchSize, LeaseSeconds = lease.TotalSeconds, HoldSeconds = hold.TotalSeconds };
        var urls = await connection.QueryAsync<ClaimedUrl>(new CommandDefinition(ClaimSql, parameters, cancellationToken: ct));
        return urls.Select(url => url with { HeldUntil = now + hold }).ToList();
    }

    public async Task Complete(ClaimedUrl url, UrlUpdate update, CrawledPage? page, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var now = timeProvider.GetUtcNow();
        var step = new Step(connection, transaction, url, now, ct);

        await ReleaseHost(step, update.Pacing);
        await Execute(step, UpdateUrlSql, UpdateParameters(url, update, page, now));
        await SavePage(step, page);
        await AddRedirectTarget(step, update);
        await transaction.CommitAsync(ct);
    }

    private static async Task SavePage(Step step, CrawledPage? page)
    {
        if (page is null)
        {
            return;
        }

        if (page.Content is { } content)
        {
            await Execute(step, InsertPageSql, PageParameters(step, content));
        }

        await NewUrlInserter.Insert(step.Connection, step.Transaction, step.Url.CrawlJobId, page.Links, step.Now, step.Ct);
    }

    private static async Task AddRedirectTarget(Step step, UrlUpdate update)
    {
        if (update.NewUrl is null)
        {
            return;
        }

        if (update.AllowedHost is not null)
        {
            await Execute(step, AllowHostSql, new { JobId = step.Url.CrawlJobId, Host = update.AllowedHost });
        }

        await NewUrlInserter.Insert(step.Connection, step.Transaction, step.Url.CrawlJobId, [update.NewUrl], step.Now, step.Ct);
    }

    private static Task<int> ReleaseHost(Step step, HostPacingUpdate? pacing)
    {
        var delay = pacing?.Delay ?? TimeSpan.FromMilliseconds(step.Url.CrawlDelayMs);
        var parameters = new
        {
            step.Url.Host,
            step.Now,
            step.Url.HeldUntil,
            DelaySeconds = delay.TotalSeconds,
            DelayMs = (int)delay.TotalMilliseconds,
            pacing?.AvgResponseMs,
            ConsecutiveFailures = pacing?.ConsecutiveFailures ?? 0
        };
        return Execute(step, pacing is null ? ReleaseHostSql : UpdateHostSql, parameters);
    }

    private static Task<int> Execute(Step step, string sql, object parameters) =>
        step.Connection.ExecuteAsync(new CommandDefinition(sql, parameters, step.Transaction, cancellationToken: step.Ct));

    private static object UpdateParameters(ClaimedUrl url, UrlUpdate update, CrawledPage? page, DateTimeOffset now) => new
    {
        UrlId = url.Id,
        Status = update.Status.ToString(),
        update.NextCrawlAt,
        update.FailCount,
        update.FailReason,
        Fetched = page is not null,
        StatusCode = page?.StatusCode,
        page?.SkipReason,
        Now = now
    };

    private static object PageParameters(Step step, PageContent content) => new
    {
        step.Url.CrawlJobId,
        UrlId = step.Url.Id,
        content.Url,
        content.NormalizedUrl,
        content.CanonicalUrl,
        content.Title,
        content.Description,
        content.Language,
        content.StatusCode,
        content.Markdown,
        content.ContentHash,
        content.Truncated,
        step.Now
    };

    private sealed record Step(NpgsqlConnection Connection, NpgsqlTransaction Transaction, ClaimedUrl Url, DateTimeOffset Now, CancellationToken Ct);
}
