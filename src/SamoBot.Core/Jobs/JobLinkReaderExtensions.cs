using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Jobs;

public static class JobLinkReaderExtensions
{
    public static async Task<JobLinkFacts?> FinalLink(this IJobLinkReader links, CrawlJob job, CancellationToken ct)
    {
        if (job.Mode == CrawlMode.Spider || job.Status is not (CrawlJobStatus.Completed or CrawlJobStatus.Failed))
        {
            return null;
        }

        var limit = job.Mode == CrawlMode.Page ? CrawlModeRules.PageMaxUrls : 2;
        var items = (await links.List(job.Id, new JobLinkQuery(JobLinkFilter.All, null, limit, 0), ct)).Items;
        if (items.Count == 0 || (job.Mode == CrawlMode.Site && items.Count > 1))
        {
            return null;
        }

        return items[^1];
    }
}
