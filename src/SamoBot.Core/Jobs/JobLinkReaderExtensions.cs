using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Jobs;

public static class JobLinkReaderExtensions
{
    private const int ProbeLimit = 2;

    public static async Task<JobLinkFacts?> FinalLink(this IJobLinkReader links, CrawlJob job, CancellationToken ct)
    {
        if (job.Status is not (CrawlJobStatus.Completed or CrawlJobStatus.Failed))
        {
            return null;
        }

        var settings = job.Settings;
        var limit = settings.ShowsPageResult ? settings.MaxUrls ?? ProbeLimit : ProbeLimit;
        var items = (await links.List(job.Id, new JobLinkQuery(JobLinkFilter.All, null, limit, 0), ct)).Items;
        return items.Count == 1 || (items.Count > 1 && settings.ShowsPageResult) ? items[^1] : null;
    }
}
