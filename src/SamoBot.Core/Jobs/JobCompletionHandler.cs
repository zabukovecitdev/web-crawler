using SamoBot.Core.Common;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Jobs;

public sealed class JobCompletionHandler(ICrawlJobRepository jobs, TimeProvider timeProvider) : IWorkHandler
{
    public Task<int> HandleBatch(CancellationToken ct) => jobs.FinishJobs(timeProvider.GetUtcNow(), ct);
}
