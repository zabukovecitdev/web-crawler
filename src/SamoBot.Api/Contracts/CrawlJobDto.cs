using SamoBot.Core.Common;
using SamoBot.Core.Domain;

namespace SamoBot.Api.Contracts;

public sealed record CrawlJobDto(
    int Id,
    Guid Token,
    string Mode,
    string Status,
    string Host,
    IReadOnlyList<string> SeedUrls,
    int? MaxDepth,
    int? MaxUrls,
    CrawlSettingsDto Settings,
    bool UseJsRendering,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    JobLinkSummary Links)
{
    public static CrawlJobDto From(CrawlJob job, JobLinkSummary? links = null) => new(
        job.Id,
        job.Token,
        job.Mode,
        job.Status.ToString(),
        HostOf(job),
        job.SeedUrls,
        job.Settings.MaxDepth,
        job.Settings.MaxUrls,
        CrawlSettingsDto.From(job.Settings),
        job.UseJsRendering,
        job.CreatedAt,
        job.StartedAt,
        job.CompletedAt,
        links ?? JobLinkSummary.Empty);

    private static string HostOf(CrawlJob job)
    {
        if (job.SeedUrls.Count > 0 && UrlNormalizer.TryClean(job.SeedUrls[0], out var clean))
        {
            return clean!.Authority;
        }

        return job.AllowedHosts.Count > 0 ? job.AllowedHosts[0] : string.Empty;
    }
}
