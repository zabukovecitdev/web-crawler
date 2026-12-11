using Dapper;
using Npgsql;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters.Postgres;

public sealed class PostgresSiteSeedStore(NpgsqlDataSource dataSource, TimeProvider timeProvider) : ISiteSeedStore
{
    public const int MaxAttempts = 3;

    private const string ClaimSql = $"""
        WITH given_up AS (
            UPDATE "{TableNames.CrawlJobs}"
            SET "Status" = 'Running', "StartedAt" = @Now, "UpdatedAt" = @Now, "SeedLeaseUntil" = NULL
            WHERE "Status" = 'Seeding' AND "SeedAttempts" >= @MaxAttempts AND ("SeedLeaseUntil" IS NULL OR "SeedLeaseUntil" < @Now)
        ),
        picked AS (
            SELECT "Id" FROM "{TableNames.CrawlJobs}"
            WHERE "Status" = 'Seeding' AND "SeedAttempts" < @MaxAttempts AND ("SeedLeaseUntil" IS NULL OR "SeedLeaseUntil" < @Now)
            ORDER BY "Id" LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE "{TableNames.CrawlJobs}" j
        SET "SeedLeaseUntil" = @Now + make_interval(secs => @LeaseSeconds), "SeedAttempts" = j."SeedAttempts" + 1, "UpdatedAt" = @Now
        FROM picked WHERE j."Id" = picked."Id"
        RETURNING {CrawlJobSql.Columns}
        """;

    private const string EnsureHostSql = $"""
        INSERT INTO "{TableNames.Hosts}" ("Host", "NextAllowedAt") VALUES (@Host, @Now) ON CONFLICT ("Host") DO NOTHING
        """;

    private const string ReserveSql = $"""
        UPDATE "{TableNames.Hosts}"
        SET "NextAllowedAt" = GREATEST("NextAllowedAt", @Now) + make_interval(secs => "CrawlDelayMs" / 1000.0)
        WHERE "Host" = @Host
        RETURNING extract(epoch FROM (("NextAllowedAt" - make_interval(secs => "CrawlDelayMs" / 1000.0)) - @Now))::float8
        """;

    private const string StartSql = $"""
        UPDATE "{TableNames.CrawlJobs}"
        SET "Status" = 'Running', "StartedAt" = @Now, "UpdatedAt" = @Now, "SeedLeaseUntil" = NULL, "SitemapUrlCount" = @Added
        WHERE "Id" = @Id AND "Status" = 'Seeding'
        """;

    static PostgresSiteSeedStore() => DapperTypeHandlers.Register();

    public async Task<CrawlJob?> ClaimSeeding(TimeSpan lease, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { Now = timeProvider.GetUtcNow(), MaxAttempts, LeaseSeconds = lease.TotalSeconds };
        return await connection.QuerySingleOrDefaultAsync<CrawlJob>(new CommandDefinition(ClaimSql, parameters, cancellationToken: ct));
    }

    public async Task<TimeSpan> ReserveFetchSlot(string host, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var parameters = new { Host = host, Now = timeProvider.GetUtcNow() };
        await connection.ExecuteAsync(new CommandDefinition(EnsureHostSql, parameters, cancellationToken: ct));
        var seconds = await connection.ExecuteScalarAsync<double?>(new CommandDefinition(ReserveSql, parameters, cancellationToken: ct));
        return seconds is > 0 ? TimeSpan.FromSeconds(seconds.Value) : TimeSpan.Zero;
    }

    public async Task<bool> FinishSeeding(CrawlJob job, IReadOnlyList<NewUrl> urls, CancellationToken ct)
    {
        var now = timeProvider.GetUtcNow();
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await JobLock.Take(connection, transaction, job.Id, ct);
        var added = await NewUrlInserter.Insert(connection, transaction, job.Id, urls, now, ct);
        var parameters = new { job.Id, Now = now, Added = added };
        var started = await connection.ExecuteAsync(new CommandDefinition(StartSql, parameters, transaction, cancellationToken: ct));
        if (started == 0)
        {
            await transaction.RollbackAsync(ct);
            return false;
        }

        await transaction.CommitAsync(ct);
        return true;
    }
}
