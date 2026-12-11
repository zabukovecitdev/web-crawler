using Dapper;
using Npgsql;

namespace SamoBot.Core.Adapters.Postgres;

internal static class JobLock
{
    private const string LockSql = $"""SELECT 1 FROM "{TableNames.CrawlJobs}" WHERE "Id" = @JobId FOR NO KEY UPDATE""";

    public static Task Take(NpgsqlConnection connection, NpgsqlTransaction transaction, int jobId, CancellationToken ct) =>
        connection.ExecuteAsync(new CommandDefinition(LockSql, new { JobId = jobId }, transaction, cancellationToken: ct));
}
