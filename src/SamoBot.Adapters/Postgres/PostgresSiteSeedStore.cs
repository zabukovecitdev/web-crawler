using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Adapters.Postgres;

public sealed class PostgresSiteSeedStore(NpgsqlDataSource dataSource, TimeProvider timeProvider) : ISiteSeedStore
{
    private const int ChunkSize = 5000;

    private const string ReadyJobsSql = $"""
        SELECT j."Id" FROM "{TableNames.CrawlJobs}" j
        WHERE j."Status" = 'Running' AND j."SeedFromSitemap" AND j."SitemapSeededAt" IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements_text(j."AllowedHosts"::jsonb) AS h(host)
              WHERE NOT EXISTS (
                  SELECT 1 FROM "{TableNames.SitemapRequests}" r
                  WHERE r."Host" = h.host
                    AND (r."CompletedAt" IS NOT NULL
                         OR (r."Attempts" >= @MaxAttempts AND (r."LeaseUntil" IS NULL OR r."LeaseUntil" < @Now)))))
        ORDER BY j."Id"
        """;

    private const string ClaimJobSql = $"""
        UPDATE "{TableNames.CrawlJobs}" SET "SitemapSeededAt" = @Now, "SitemapUrlCount" = 0
        WHERE "Id" = @JobId AND "Status" = 'Running' AND "SitemapSeededAt" IS NULL
        RETURNING COALESCE("MaxUrls", 2147483647)
        """;

    private const string CountSql = $"""
        UPDATE "{TableNames.CrawlJobs}" SET "SitemapUrlCount" = (
            SELECT count(*) FROM "{TableNames.SitemapUrls}" s
            WHERE s."Host" IN (SELECT jsonb_array_elements_text("AllowedHosts"::jsonb)))
        WHERE "Id" = @JobId
        RETURNING "SitemapUrlCount"
        """;

    private const string ChunkSql = $"""
        SELECT s."Id", s."Host", s."Loc", s."NormalizedLoc" FROM "{TableNames.SitemapUrls}" s
        WHERE s."Host" IN (SELECT jsonb_array_elements_text("AllowedHosts"::jsonb) FROM "{TableNames.CrawlJobs}" WHERE "Id" = @JobId)
          AND s."Id" > @After
        ORDER BY s."Id" LIMIT @Size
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
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var now = timeProvider.GetUtcNow();
        var cap = await connection.ExecuteScalarAsync<int?>(
            new CommandDefinition(ClaimJobSql, new { JobId = jobId, Now = now }, transaction, cancellationToken: ct));
        if (cap is null)
        {
            await transaction.RollbackAsync(ct);
            return null;
        }

        await InsertChunks(connection, transaction, new SeedTarget(jobId, cap.Value, now), ct);
        var count = await connection.ExecuteScalarAsync<int>(
            new CommandDefinition(CountSql, new { JobId = jobId }, transaction, cancellationToken: ct));
        await transaction.CommitAsync(ct);
        return count;
    }

    private static async Task InsertChunks(NpgsqlConnection connection, NpgsqlTransaction transaction, SeedTarget target, CancellationToken ct)
    {
        var read = 0;
        var after = 0L;
        while (read < target.Cap)
        {
            var chunk = await ReadChunk(connection, transaction, target.JobId, after, ct);
            if (chunk.Count == 0)
            {
                return;
            }

            var urls = chunk.Select(row => new NewUrl(target.JobId, row.Loc, row.NormalizedLoc, row.Host, 0)).ToList();
            await NewUrlInserter.Insert(connection, transaction, target.JobId, urls, target.Now, ct);
            read += chunk.Count;
            after = chunk[^1].Id;
        }
    }

    private static async Task<IReadOnlyList<ChunkRow>> ReadChunk(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int jobId, long after, CancellationToken ct)
    {
        var parameters = new { JobId = jobId, After = after, Size = ChunkSize };
        var rows = await connection.QueryAsync<ChunkRow>(new CommandDefinition(ChunkSql, parameters, transaction, cancellationToken: ct));
        return rows.ToList();
    }

    private sealed record SeedTarget(int JobId, int Cap, DateTimeOffset Now);

    private sealed record ChunkRow(long Id, string Host, string Loc, string NormalizedLoc);
}
