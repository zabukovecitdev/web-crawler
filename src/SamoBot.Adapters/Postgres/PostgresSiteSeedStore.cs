using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Adapters.Postgres;

public sealed class PostgresSiteSeedStore(NpgsqlDataSource dataSource, TimeProvider timeProvider) : ISiteSeedStore
{
    private const int ChunkSize = 5000;

    private const string UnseededJobsSql = $"""
        SELECT "Id" FROM "{TableNames.CrawlJobs}"
        WHERE "Status" = 'Running' AND "Mode" = 'Site' AND "SitemapSeededAt" IS NULL AND jsonb_exists("AllowedHosts"::jsonb, @Host)
        ORDER BY "Id"
        """;

    private const string AbandonedHostsSql = $"""
        SELECT DISTINCT r."Host" FROM "{TableNames.SitemapRequests}" r
        JOIN "{TableNames.CrawlJobs}" j
          ON j."Status" = 'Running' AND j."Mode" = 'Site' AND j."SitemapSeededAt" IS NULL AND jsonb_exists(j."AllowedHosts"::jsonb, r."Host")
        WHERE r."CompletedAt" IS NULL AND r."Attempts" >= @MaxAttempts AND (r."LeaseUntil" IS NULL OR r."LeaseUntil" < @Now)
        """;

    private const string ClaimJobSql = $"""
        UPDATE "{TableNames.CrawlJobs}" SET "SitemapSeededAt" = @Now, "SitemapUrlCount" = 0
        WHERE "Id" = @JobId AND "Status" = 'Running' AND "SitemapSeededAt" IS NULL
        RETURNING "Id"
        """;

    private const string CountSql = $"""UPDATE "{TableNames.CrawlJobs}" SET "SitemapUrlCount" = @Count WHERE "Id" = @JobId""";

    private const string ChunkSql = $"""
        SELECT "Id", "Loc", "NormalizedLoc" FROM "{TableNames.SitemapUrls}"
        WHERE "Host" = @Host AND "Id" > @After ORDER BY "Id" LIMIT @Size
        """;

    static PostgresSiteSeedStore() => DapperTypeHandlers.Register();

    public async Task<IReadOnlyList<SiteSeeded>> SeedHost(string host, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var jobIds = await connection.QueryAsync<int>(new CommandDefinition(UnseededJobsSql, new { Host = host }, cancellationToken: ct));
        var seeded = new List<SiteSeeded>();
        foreach (var jobId in jobIds)
        {
            var urls = await SeedJob(connection, jobId, host, ct);
            if (urls is not null)
            {
                seeded.Add(new SiteSeeded(jobId, urls.Value));
            }
        }

        return seeded;
    }

    public async Task<IReadOnlyList<SiteSeeded>> SeedAbandoned(int maxAttempts, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { MaxAttempts = maxAttempts, Now = timeProvider.GetUtcNow() };
        var hosts = await connection.QueryAsync<string>(new CommandDefinition(AbandonedHostsSql, parameters, cancellationToken: ct));
        var seeded = new List<SiteSeeded>();
        foreach (var host in hosts)
        {
            seeded.AddRange(await SeedHost(host, ct));
        }

        return seeded;
    }

    private async Task<int?> SeedJob(NpgsqlConnection connection, int jobId, string host, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var now = timeProvider.GetUtcNow();
        var claimed = await connection.ExecuteScalarAsync<int?>(
            new CommandDefinition(ClaimJobSql, new { JobId = jobId, Now = now }, transaction, cancellationToken: ct));
        if (claimed is null)
        {
            await transaction.RollbackAsync(ct);
            return null;
        }

        var count = await InsertChunks(connection, transaction, new SeedTarget(jobId, host, now), ct);
        await connection.ExecuteAsync(new CommandDefinition(CountSql, new { JobId = jobId, Count = count }, transaction, cancellationToken: ct));
        await transaction.CommitAsync(ct);
        return count;
    }

    private static async Task<int> InsertChunks(NpgsqlConnection connection, NpgsqlTransaction transaction, SeedTarget target, CancellationToken ct)
    {
        var total = 0;
        var chunk = await ReadChunk(connection, transaction, target.Host, 0, ct);
        while (chunk.Count > 0)
        {
            var urls = chunk.Select(row => new NewUrl(target.JobId, row.Loc, row.NormalizedLoc, target.Host, 0)).ToList();
            await NewUrlInserter.Insert(connection, transaction, target.JobId, urls, target.Now, ct);
            total += chunk.Count;
            chunk = await ReadChunk(connection, transaction, target.Host, chunk[^1].Id, ct);
        }

        return total;
    }

    private static async Task<IReadOnlyList<ChunkRow>> ReadChunk(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string host, long after, CancellationToken ct)
    {
        var parameters = new { Host = host, After = after, Size = ChunkSize };
        var rows = await connection.QueryAsync<ChunkRow>(new CommandDefinition(ChunkSql, parameters, transaction, cancellationToken: ct));
        return rows.ToList();
    }

    private sealed record SeedTarget(int JobId, string Host, DateTimeOffset Now);

    private sealed record ChunkRow
    {
        public long Id { get; init; }
        public string Loc { get; init; } = string.Empty;
        public string NormalizedLoc { get; init; } = string.Empty;
    }
}
