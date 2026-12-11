using System.Text.Json;
using Dapper;
using Npgsql;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

public static class PostgresTestData
{
    public static Task<int> InsertJob(
        NpgsqlDataSource dataSource,
        string status = "Running",
        string allowedHosts = """["a.example"]""",
        int? maxUrls = null,
        CrawlSettings? settings = null,
        string scope = "site") =>
        Scalar<int>(
            dataSource,
            """
            INSERT INTO "CrawlJobs" ("Token", "Owner", "ConversationId", "IdempotencyKey", "RequestHash", "Url", "Scope", "MaxPages", "MaxDepth",
                                     "Settings", "AllowedHosts", "Status", "CreatedAt", "UpdatedAt", "ExpiresAt")
            VALUES (gen_random_uuid(), 'owner', 'conv', md5(random()::text) || md5(random()::text), repeat('0', 64), 'https://a.example/', @scope,
                    100, 5, @json::jsonb, @allowedHosts, @status, @now, @now, @expires)
            RETURNING "Id"
            """,
            new
            {
                status,
                allowedHosts,
                scope,
                now = TestData.Now,
                expires = TestData.Now.AddDays(7),
                json = JsonSerializer.Serialize((settings ?? new CrawlSettings()) with { MaxUrls = maxUrls ?? settings?.MaxUrls }, JsonDefaults.Options)
            });

    public static async Task<int> InsertUrl(
        NpgsqlDataSource dataSource,
        int jobId,
        string url,
        int depth = 0,
        string status = "Idle",
        DateTimeOffset? nextCrawlAt = null)
    {
        var host = new Uri(url).Host;
        await using var connection = await dataSource.OpenConnectionAsync();
        await connection.ExecuteAsync(
            """INSERT INTO "Hosts" ("Host", "NextAllowedAt") VALUES (@host, @due) ON CONFLICT DO NOTHING""",
            new { host, due = TestData.Now });
        return await connection.ExecuteScalarAsync<int>(
            """
            INSERT INTO "DiscoveredUrls" ("Host", "Url", "NormalizedUrl", "Status", "NextCrawlAt", "CrawlJobId", "Depth")
            VALUES (@host, @url, @url, @status, @next, @jobId, @depth) RETURNING "Id"
            """,
            new { host, url, status, next = nextCrawlAt ?? TestData.Now, jobId, depth });
    }

    public static Task<int> SetSeed(NpgsqlDataSource dataSource, int urlId, bool isSeed = true) =>
        Scalar<int>(dataSource, """UPDATE "DiscoveredUrls" SET "IsSeed" = @isSeed WHERE "Id" = @urlId RETURNING "Id" """, new { urlId, isSeed });

    public static Task<T> Scalar<T>(NpgsqlDataSource dataSource, string sql, object? parameters = null) =>
        Run(dataSource, async connection => (await connection.ExecuteScalarAsync<T>(sql, parameters))!);

    public static Task<dynamic> Row(NpgsqlDataSource dataSource, string sql, object? parameters = null) =>
        Run(dataSource, connection => connection.QuerySingleAsync(sql, parameters));

    public static Task<IReadOnlyList<T>> Rows<T>(NpgsqlDataSource dataSource, string sql, object? parameters = null) =>
        Run(dataSource, async connection => (IReadOnlyList<T>)(await connection.QueryAsync<T>(sql, parameters)).ToList());

    private static async Task<T> Run<T>(NpgsqlDataSource dataSource, Func<NpgsqlConnection, Task<T>> action)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        return await action(connection);
    }
}
