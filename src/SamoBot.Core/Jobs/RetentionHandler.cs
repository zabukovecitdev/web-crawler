using SamoBot.Core.Common;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Jobs;

public sealed class RetentionHandler(ICrawlJobRepository jobs, TimeProvider timeProvider) : IWorkHandler
{
    public const int BatchSize = 50;

    public Task<int> HandleBatch(CancellationToken ct) => jobs.DeleteExpired(timeProvider.GetUtcNow(), BatchSize, ct);
}
