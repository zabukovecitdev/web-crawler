using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters.Postgres;

public sealed class PostgresCrawlJobRepository(NpgsqlDataSource dataSource) : ICrawlJobRepository
{
    private const string ByTokenSql = $"""SELECT {CrawlJobSql.Columns} FROM "{TableNames.CrawlJobs}" j WHERE j."Token" = @Token""";

    private const string ByKeySql = $"""SELECT {CrawlJobSql.Columns} FROM "{TableNames.CrawlJobs}" j WHERE j."IdempotencyKey" = @Key""";

    private const string ListSql = $"""
        SELECT {CrawlJobSql.Columns} FROM "{TableNames.CrawlJobs}" j
        WHERE j."Owner" = @Owner AND (@Before = 0 OR j."Id" < @Before)
        ORDER BY j."Id" DESC LIMIT @Limit
        """;

    private const string InsertSql = $"""
        INSERT INTO "{TableNames.CrawlJobs}"
            ("Token", "Owner", "ConversationId", "IdempotencyKey", "RequestHash", "Url", "Scope", "MaxPages", "MaxDepth",
             "Settings", "AllowedHosts", "Status", "CreatedAt", "UpdatedAt", "StartedAt", "ExpiresAt")
        VALUES
            (@Token, @Owner, @ConversationId, @IdempotencyKey, @RequestHash, @Url, @Scope, @MaxPages, @MaxDepth,
             @Settings::jsonb, @AllowedHosts, @Status, @CreatedAt, @UpdatedAt, @StartedAt, @ExpiresAt)
        ON CONFLICT ("IdempotencyKey") DO NOTHING
        RETURNING "Id"
        """;

    private const string RetireSql = $"""UPDATE "{TableNames.CrawlJobs}" SET "IdempotencyKey" = NULL WHERE "Id" = @Id""";

    private const string CountActiveSql = $"""
        SELECT count(*)::int FROM "{TableNames.CrawlJobs}" WHERE "Owner" = @Owner AND "Status" IN ('Seeding', 'Running')
        """;

    private const string CancelSql = $"""
        UPDATE "{TableNames.CrawlJobs}" SET "Status" = 'Cancelled', "CompletedAt" = @CompletedAt, "UpdatedAt" = @UpdatedAt
        WHERE "Id" = @Id AND "Status" IN ('Seeding', 'Running')
        """;

    private const string FinishSql = $"""
        WITH done AS (
            SELECT j."Id", NOT EXISTS (SELECT 1 FROM "{TableNames.Pages}" p WHERE p."CrawlJobId" = j."Id") AS empty
            FROM "{TableNames.CrawlJobs}" j
            WHERE j."Status" = 'Running'
              AND NOT EXISTS (SELECT 1 FROM "{TableNames.DiscoveredUrls}" u
                              WHERE u."CrawlJobId" = j."Id" AND u."Status" IN ('Idle', 'InFlight'))
            FOR UPDATE OF j SKIP LOCKED
        )
        UPDATE "{TableNames.CrawlJobs}" j
        SET "Status" = CASE WHEN d.empty THEN 'Failed' ELSE 'Completed' END, "CompletedAt" = @Now, "UpdatedAt" = @Now
        FROM done d WHERE j."Id" = d."Id"
        """;

    private const string DeleteExpiredSql = $"""
        DELETE FROM "{TableNames.CrawlJobs}" WHERE "Id" IN (
            SELECT "Id" FROM "{TableNames.CrawlJobs}" WHERE "ExpiresAt" < @Now ORDER BY "Id" LIMIT @BatchSize FOR UPDATE SKIP LOCKED)
        """;

    static PostgresCrawlJobRepository() => DapperTypeHandlers.Register();

    public Task<CrawlJob?> FindByToken(Guid token, CancellationToken ct) => Single(ByTokenSql, new { Token = token }, ct);

    public Task<CrawlJob?> FindByKey(string idempotencyKey, CancellationToken ct) => Single(ByKeySql, new { Key = idempotencyKey }, ct);

    public async Task<IReadOnlyList<CrawlJob>> List(string owner, long beforeId, int limit, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var rows = await connection.QueryAsync<CrawlJob>(
            new CommandDefinition(ListSql, new { Owner = owner, Before = beforeId, Limit = limit }, cancellationToken: ct));
        return rows.ToList();
    }

    public async Task<CrawlJob> InsertOrGet(CrawlJob job, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var id = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(InsertSql, Parameters(job), transaction, cancellationToken: ct));
        if (id is null)
        {
            await transaction.RollbackAsync(ct);
            return await FindByKey(job.IdempotencyKey, ct)
                ?? throw new InvalidOperationException("A crawl job holds the idempotency key but could not be read.");
        }

        var seed = job.Seed() with { CrawlJobId = id.Value };
        await NewUrlInserter.Insert(connection, transaction, id.Value, [seed], job.CreatedAt, ct);
        await transaction.CommitAsync(ct);
        return await FindByToken(job.Token, ct) ?? throw new InvalidOperationException("The new crawl job could not be read.");
    }

    public Task Retire(int jobId, CancellationToken ct) => Execute(RetireSql, new { Id = jobId }, ct);

    public async Task<int> CountActive(string owner, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.ExecuteScalarAsync<int>(new CommandDefinition(CountActiveSql, new { Owner = owner }, cancellationToken: ct));
    }

    public async Task<bool> Cancel(CrawlJob job, CancellationToken ct) =>
        await Execute(CancelSql, new { job.Id, job.CompletedAt, job.UpdatedAt }, ct) > 0;

    public Task<int> FinishJobs(DateTimeOffset now, CancellationToken ct) => Execute(FinishSql, new { Now = now }, ct);

    public Task<int> DeleteExpired(DateTimeOffset now, int batchSize, CancellationToken ct) =>
        Execute(DeleteExpiredSql, new { Now = now, BatchSize = batchSize }, ct);

    private async Task<CrawlJob?> Single(string sql, object parameters, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<CrawlJob>(new CommandDefinition(sql, parameters, cancellationToken: ct));
    }

    private async Task<int> Execute(string sql, object parameters, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await connection.ExecuteAsync(new CommandDefinition(sql, parameters, cancellationToken: ct));
    }

    private static object Parameters(CrawlJob job) => new
    {
        job.Token,
        job.Owner,
        job.ConversationId,
        job.IdempotencyKey,
        job.RequestHash,
        job.Url,
        Scope = job.Scope.Name(),
        job.MaxPages,
        job.MaxDepth,
        job.Settings,
        job.AllowedHosts,
        Status = job.Status.ToString(),
        job.CreatedAt,
        job.UpdatedAt,
        job.StartedAt,
        job.ExpiresAt
    };
}
