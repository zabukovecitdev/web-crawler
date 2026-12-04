using System.Text.Json;
using Dapper;
using Npgsql;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Adapters.Postgres;

public sealed class PostgresCrawlJobRepository(NpgsqlDataSource dataSource) : ICrawlJobRepository
{
    private const string Columns = $"""
        j."Id", j."OwnerUserId", j."SeedUrls", j."AllowedHosts", j."UseJsRendering", j."Mode", j."Settings", j."Token",
        {SeedSql.SeededAt} AS "SitemapSeededAt", {SeedSql.UrlCount} AS "SitemapUrlCount",
        j."CreatedAt", j."Status", j."UpdatedAt", j."StartedAt", j."CompletedAt"
        """;

    private const string GetSql = $"""SELECT {Columns} FROM "{TableNames.CrawlJobs}" j WHERE j."Id" = @Id""";

    private const string GetByTokenSql = $"""SELECT {Columns} FROM "{TableNames.CrawlJobs}" j WHERE j."Token" = @Token""";

    private const string ListSql = $"""SELECT {Columns} FROM "{TableNames.CrawlJobs}" j ORDER BY j."Id" DESC LIMIT @Limit""";

    private const string InsertSql = $"""
        INSERT INTO "{TableNames.CrawlJobs}"
            ("OwnerUserId", "Status", "SeedUrls", "AllowedHosts", "UseJsRendering", "Mode", "Settings", "Token", "CreatedAt", "UpdatedAt")
        VALUES
            (@OwnerUserId, @Status, @SeedUrls, @AllowedHosts, @UseJsRendering, @Mode, @Settings::jsonb, @Token, @CreatedAt, @UpdatedAt)
        RETURNING "Id"
        """;

    private const string SaveSql = $"""
        UPDATE "{TableNames.CrawlJobs}"
        SET "Status" = @Status, "UpdatedAt" = @UpdatedAt, "StartedAt" = @StartedAt, "CompletedAt" = @CompletedAt
        WHERE "Id" = @Id
        """;

    private const string CompleteSql = $"""
        UPDATE "{TableNames.CrawlJobs}" j
        SET "Status" = 'Completed', "CompletedAt" = @Now, "UpdatedAt" = @Now
        WHERE j."Status" = 'Running'
          AND (NOT {JobSettingsSql.SeedFromSitemap} OR {SeedSql.AllowedHostsSeeded})
          AND NOT EXISTS (
              SELECT 1 FROM "{TableNames.DiscoveredUrls}" u
              WHERE u."CrawlJobId" = j."Id"
                AND (u."Status" = 'InFlight'
                     OR (u."Status" = 'Idle' AND (u."LastCrawlAt" IS NULL OR u."FailCount" > 0))))
          AND NOT EXISTS (
              SELECT 1 FROM "{TableNames.UrlFetches}" f
              JOIN "{TableNames.DiscoveredUrls}" u ON u."Id" = f."DiscoveredUrlId"
              WHERE u."CrawlJobId" = j."Id" AND f."ParsedAt" IS NULL AND f."ObjectName" IS NOT NULL)
        RETURNING j."Id"
        """;

    static PostgresCrawlJobRepository() => DapperTypeHandlers.Register();

    public async Task<CrawlJob?> Find(int id, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<CrawlJob>(new CommandDefinition(GetSql, new { Id = id }, cancellationToken: ct));
    }

    public async Task<CrawlJob?> FindByToken(Guid token, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<CrawlJob>(new CommandDefinition(GetByTokenSql, new { Token = token }, cancellationToken: ct));
    }

    public async Task<IReadOnlyList<CrawlJob>> ListRecent(int limit, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var jobs = await connection.QueryAsync<CrawlJob>(new CommandDefinition(ListSql, new { Limit = limit }, cancellationToken: ct));
        return jobs.ToList();
    }

    public async Task<int> Insert(CrawlJob job, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.ExecuteScalarAsync<int>(new CommandDefinition(InsertSql, Parameters(job), cancellationToken: ct));
    }

    public async Task Save(CrawlJob job, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(SaveSql, Parameters(job), cancellationToken: ct));
    }

    public async Task<IReadOnlyList<int>> CompleteFinishedJobs(DateTimeOffset now, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var ids = await connection.QueryAsync<int>(new CommandDefinition(CompleteSql, new { Now = now }, cancellationToken: ct));
        return ids.ToList();
    }

    private static object Parameters(CrawlJob job) => new
    {
        job.Id,
        job.OwnerUserId,
        Status = job.Status.ToString(),
        SeedUrls = JsonSerializer.Serialize(job.SeedUrls, JsonDefaults.Options),
        AllowedHosts = JsonSerializer.Serialize(job.AllowedHosts, JsonDefaults.Options),
        job.UseJsRendering,
        job.Mode,
        Settings = JsonSerializer.Serialize(job.Settings, JsonDefaults.Options),
        job.Token,
        job.CreatedAt,
        job.UpdatedAt,
        job.StartedAt,
        job.CompletedAt
    };
}
