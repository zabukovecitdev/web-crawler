using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Adapters.Postgres;

public sealed class PostgresSiteSeedStore(NpgsqlDataSource dataSource, TimeProvider timeProvider) : ISiteSeedStore
{
    private const int ChunkSize = 5000;

    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(5);

    private const string ReadyJobsSql = $"""
        SELECT j."Id" FROM "{TableNames.CrawlJobs}" j
        WHERE j."Status" = 'Running' AND {JobSettingsSql.SeedFromSitemap} AND j."SitemapSeededAt" IS NULL
          AND (j."SitemapSeedLeaseUntil" IS NULL OR j."SitemapSeedLeaseUntil" < @Now)
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements_text(j."AllowedHosts"::jsonb) AS h(host)
              WHERE NOT EXISTS (
                  SELECT 1 FROM "{TableNames.SitemapRequests}" r
                  WHERE r."Host" = h.host
                    AND (r."CompletedAt" IS NOT NULL
                         OR (r."Attempts" >= @MaxAttempts AND (r."LeaseUntil" IS NULL OR r."LeaseUntil" < @Now)))))
        ORDER BY j."Id"
        """;

    private const string ClaimSql = $"""
        UPDATE "{TableNames.CrawlJobs}" j
        SET "SitemapSeedLeaseUntil" = @LeaseUntil, "SitemapUrlCount" = COALESCE(j."SitemapUrlCount", 0)
        WHERE j."Id" = @JobId AND j."Status" = 'Running' AND {JobSettingsSql.SeedFromSitemap} AND j."SitemapSeededAt" IS NULL
          AND (j."SitemapSeedLeaseUntil" IS NULL OR j."SitemapSeedLeaseUntil" < @Now)
        RETURNING "SitemapSeedCursor"
        """;

    private const string RowsSql = $"""
        SELECT s."Id", s."Host", s."Loc", s."NormalizedLoc" FROM "{TableNames.SitemapUrls}" s
        WHERE s."Host" IN (SELECT jsonb_array_elements_text("AllowedHosts"::jsonb) FROM "{TableNames.CrawlJobs}" WHERE "Id" = @JobId)
          AND s."Id" > @After
        ORDER BY s."Id" LIMIT @Size
        """;

    private const string ProgressSql = $"""
        WITH state AS (
            SELECT j."Id", @LastChunk OR (SELECT count(*) FROM "{TableNames.DiscoveredUrls}" u WHERE u."CrawlJobId" = j."Id")
                >= COALESCE({JobSettingsSql.MaxUrls}, 2147483647) AS done
            FROM "{TableNames.CrawlJobs}" j WHERE j."Id" = @JobId
        )
        UPDATE "{TableNames.CrawlJobs}" j
        SET "SitemapUrlCount" = j."SitemapUrlCount" + @Inserted,
            "SitemapSeedCursor" = @Cursor,
            "SitemapSeedLeaseUntil" = CASE WHEN s.done THEN NULL ELSE @LeaseUntil END,
            "SitemapSeededAt" = CASE WHEN s.done THEN @Now END
        FROM state s
        WHERE j."Id" = s."Id" AND j."Status" = 'Running' AND j."SitemapSeedLeaseUntil" = @Held AND j."SitemapSeededAt" IS NULL
        RETURNING j."SitemapUrlCount" AS "Urls", s.done AS "Done"
        """;

    static PostgresSiteSeedStore() => DapperTypeHandlers.Register();

    public async Task<IReadOnlyList<SiteSeeded>> SeedReady(int maxAttempts, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { MaxAttempts = maxAttempts, Now = timeProvider.GetUtcNow() };
        var jobIds = await connection.QueryAsync<int>(new CommandDefinition(ReadyJobsSql, parameters, cancellationToken: ct));
        var seeded = new List<SiteSeeded>();
        foreach (var jobId in jobIds)
        {
            var urls = await SeedJob(connection, jobId, ct);
            if (urls is not null)
            {
                seeded.Add(new SiteSeeded(jobId, urls.Value));
            }
        }

        return seeded;
    }

    private async Task<int?> SeedJob(NpgsqlConnection connection, int jobId, CancellationToken ct)
    {
        var now = timeProvider.GetUtcNow();
        var held = now + Lease;
        var claim = new CommandDefinition(ClaimSql, new { JobId = jobId, Now = now, LeaseUntil = held }, cancellationToken: ct);
        var cursor = await connection.ExecuteScalarAsync<long?>(claim);
        return cursor is null ? null : await InsertChunks(connection, new Seeding(jobId, cursor.Value, held), ct);
    }

    private async Task<int?> InsertChunks(NpgsqlConnection connection, Seeding seeding, CancellationToken ct)
    {
        while (true)
        {
            var rows = await ReadRows(connection, seeding, ct);
            var renewed = timeProvider.GetUtcNow() + Lease;
            var progress = await Apply(connection, seeding, new Chunk(rows, renewed), ct);
            if (progress is null || progress.Done)
            {
                return progress?.Urls;
            }

            seeding = seeding with { Cursor = rows[^1].Id, Held = renewed };
        }
    }

    private static async Task<IReadOnlyList<ChunkRow>> ReadRows(NpgsqlConnection connection, Seeding seeding, CancellationToken ct)
    {
        var parameters = new { seeding.JobId, After = seeding.Cursor, Size = ChunkSize };
        var rows = await connection.QueryAsync<ChunkRow>(new CommandDefinition(RowsSql, parameters, cancellationToken: ct));
        return rows.ToList();
    }

    private async Task<Progress?> Apply(NpgsqlConnection connection, Seeding seeding, Chunk chunk, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var urls = chunk.Rows.Select(row => new NewUrl(seeding.JobId, row.Loc, row.NormalizedLoc, row.Host, 0)).ToList();
        var inserted = await NewUrlInserter.Insert(connection, transaction, seeding.JobId, urls, timeProvider.GetUtcNow(), ct);
        var parameters = new
        {
            seeding.JobId,
            seeding.Held,
            LeaseUntil = chunk.Renewed,
            Now = timeProvider.GetUtcNow(),
            Inserted = inserted,
            Cursor = chunk.Rows.Count == 0 ? seeding.Cursor : chunk.Rows[^1].Id,
            LastChunk = chunk.Rows.Count < ChunkSize
        };
        var progress = await connection.QuerySingleOrDefaultAsync<Progress>(new CommandDefinition(ProgressSql, parameters, transaction, cancellationToken: ct));
        await (progress is null ? transaction.RollbackAsync(ct) : transaction.CommitAsync(ct));
        return progress;
    }

    private sealed record Seeding(int JobId, long Cursor, DateTimeOffset Held);

    private sealed record Chunk(IReadOnlyList<ChunkRow> Rows, DateTimeOffset Renewed);

    private sealed record ChunkRow(long Id, string Host, string Loc, string NormalizedLoc);

    private sealed record Progress(int Urls, bool Done);
}
