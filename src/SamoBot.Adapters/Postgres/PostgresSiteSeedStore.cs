using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Adapters.Postgres;

public sealed class PostgresSiteSeedStore(NpgsqlDataSource dataSource, TimeProvider timeProvider) : ISiteSeedStore
{
    private const int ChunkSize = 5000;

    private const string ReadyHostsSql = $"""
        SELECT j."Id" AS "JobId", h.host AS "Host"
        FROM "{TableNames.CrawlJobs}" j, jsonb_array_elements_text(j."AllowedHosts"::jsonb) WITH ORDINALITY AS h(host, ord)
        WHERE j."Status" = 'Running' AND {JobSettingsSql.SeedFromSitemap}
          AND NOT EXISTS (
              SELECT 1 FROM "{TableNames.JobSeedHosts}" s
              WHERE s."JobId" = j."Id" AND s."Host" = h.host AND s."SeededAt" IS NOT NULL)
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements_text(j."AllowedHosts"::jsonb) AS a(host)
              WHERE NOT EXISTS (
                  SELECT 1 FROM "{TableNames.SitemapRequests}" r
                  WHERE r."Host" = a.host
                    AND (r."CompletedAt" IS NOT NULL
                         OR (r."Attempts" >= @MaxAttempts AND (r."LeaseUntil" IS NULL OR r."LeaseUntil" < @Now)))))
        ORDER BY j."Id", h.ord
        """;

    private const string StartHostSql = $"""
        INSERT INTO "{TableNames.JobSeedHosts}" ("JobId", "Host") VALUES (@JobId, @Host) ON CONFLICT ("JobId", "Host") DO NOTHING
        """;

    private const string CursorSql = $"""
        SELECT "Cursor" FROM "{TableNames.JobSeedHosts}" WHERE "JobId" = @JobId AND "Host" = @Host AND "SeededAt" IS NULL
        """;

    private const string RowsSql = $"""
        SELECT s."Id", s."Loc", s."NormalizedLoc" FROM "{TableNames.SitemapUrls}" s
        WHERE s."Host" = @Host AND s."Id" > @After
        ORDER BY s."Id" LIMIT @Size
        """;

    private const string MoveSql = $"""
        UPDATE "{TableNames.JobSeedHosts}" s
        SET "Cursor" = @Cursor, "Inserted" = s."Inserted" + @Inserted,
            "SeededAt" = CASE WHEN @LastChunk
                OR (SELECT count(*) FROM "{TableNames.DiscoveredUrls}" u WHERE u."CrawlJobId" = j."Id") >= COALESCE({JobSettingsSql.MaxUrls}, 2147483647)
                THEN @Now END
        FROM "{TableNames.CrawlJobs}" j
        WHERE s."JobId" = @JobId AND s."Host" = @Host AND s."Cursor" = @Held AND s."SeededAt" IS NULL
          AND j."Id" = s."JobId" AND j."Status" = 'Running'
        RETURNING s."SeededAt" IS NOT NULL
        """;

    private const string JobUrlsSql = $"""
        SELECT CASE WHEN {SeedSql.AllowedHostsSeeded} THEN COALESCE({SeedSql.UrlCount}, 0) END
        FROM "{TableNames.CrawlJobs}" j WHERE j."Id" = @JobId
        """;

    static PostgresSiteSeedStore() => DapperTypeHandlers.Register();

    public async Task<IReadOnlyList<SiteSeeded>> SeedReady(int maxAttempts, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { MaxAttempts = maxAttempts, Now = timeProvider.GetUtcNow() };
        var ready = await connection.QueryAsync<ReadyHost>(new CommandDefinition(ReadyHostsSql, parameters, cancellationToken: ct));
        var seeded = new List<SiteSeeded>();
        foreach (var host in ready)
        {
            var urls = await SeedHost(connection, host, ct);
            if (urls is not null)
            {
                seeded.Add(new SiteSeeded(host.JobId, urls.Value));
            }
        }

        return seeded;
    }

    private static async Task<long?> StartHost(NpgsqlConnection connection, ReadyHost host, CancellationToken ct)
    {
        var parameters = new { host.JobId, host.Host };
        await connection.ExecuteAsync(new CommandDefinition(StartHostSql, parameters, cancellationToken: ct));
        return await connection.ExecuteScalarAsync<long?>(new CommandDefinition(CursorSql, parameters, cancellationToken: ct));
    }

    private async Task<int?> SeedHost(NpgsqlConnection connection, ReadyHost host, CancellationToken ct)
    {
        var cursor = await StartHost(connection, host, ct);
        while (cursor is not null)
        {
            var rows = await ReadRows(connection, host.Host, cursor.Value, ct);
            var chunk = new Chunk(host, cursor.Value, rows);
            var progress = await Apply(connection, chunk, ct);
            if (progress is null || progress.HostDone)
            {
                return progress?.JobUrls;
            }

            cursor = rows[^1].Id;
        }

        return null;
    }

    private static async Task<IReadOnlyList<UrlRow>> ReadRows(NpgsqlConnection connection, string host, long after, CancellationToken ct)
    {
        var rows = await connection.QueryAsync<UrlRow>(new CommandDefinition(RowsSql, new { Host = host, After = after, Size = ChunkSize }, cancellationToken: ct));
        return rows.ToList();
    }

    private async Task<Progress?> Apply(NpgsqlConnection connection, Chunk chunk, CancellationToken ct)
    {
        var now = timeProvider.GetUtcNow();
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await JobLock.Take(connection, transaction, chunk.Host.JobId, ct);
        var urls = chunk.Rows.Select(row => new NewUrl(chunk.Host.JobId, row.Loc, row.NormalizedLoc, chunk.Host.Host, 0)).ToList();
        var inserted = await NewUrlInserter.Insert(connection, transaction, chunk.Host.JobId, urls, now, ct);
        var hostDone = await Move(connection, transaction, chunk, new Moved(inserted, now), ct);
        if (hostDone is null)
        {
            await transaction.RollbackAsync(ct);
            return null;
        }

        var jobUrls = hostDone.Value ? await JobUrls(connection, transaction, chunk.Host.JobId, ct) : null;
        await transaction.CommitAsync(ct);
        return new Progress(hostDone.Value, jobUrls);
    }

    private static Task<int?> JobUrls(NpgsqlConnection connection, NpgsqlTransaction transaction, int jobId, CancellationToken ct) =>
        connection.ExecuteScalarAsync<int?>(new CommandDefinition(JobUrlsSql, new { JobId = jobId }, transaction, cancellationToken: ct));

    private static Task<bool?> Move(NpgsqlConnection connection, NpgsqlTransaction transaction, Chunk chunk, Moved moved, CancellationToken ct)
    {
        var parameters = new
        {
            chunk.Host.JobId,
            chunk.Host.Host,
            Held = chunk.Cursor,
            Cursor = chunk.Rows.Count == 0 ? chunk.Cursor : chunk.Rows[^1].Id,
            moved.Inserted,
            LastChunk = chunk.Rows.Count < ChunkSize,
            moved.Now
        };

        return connection.ExecuteScalarAsync<bool?>(new CommandDefinition(MoveSql, parameters, transaction, cancellationToken: ct));
    }

    private sealed record ReadyHost(int JobId, string Host);

    private sealed record UrlRow(long Id, string Loc, string NormalizedLoc);

    private sealed record Chunk(ReadyHost Host, long Cursor, IReadOnlyList<UrlRow> Rows);

    private sealed record Moved(int Inserted, DateTimeOffset Now);

    private sealed record Progress(bool HostDone, int? JobUrls);
}
