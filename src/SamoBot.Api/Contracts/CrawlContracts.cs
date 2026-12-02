using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Api.Contracts;

public sealed class CreateCrawlRequest
{
    public string Mode { get; set; } = string.Empty;
    public string Url { get; set; } = string.Empty;
    public bool? UseJsRendering { get; set; }
    public int? LinkLimit { get; set; }
    public int? MaxDepth { get; set; }
    public bool? FollowExternalLinks { get; set; }
}

public sealed record CrawlStartedDto(Guid Token, int JobId, string Mode, string Status, string StatusUrl);

public sealed record CrawlCountsDto(int Discovered, int Fetched, int Stored, int Indexed, int Failed, int Skipped)
{
    public static CrawlCountsDto From(JobLinkSummary links) => new(
        links.Total,
        links.Total - links.Queued - links.Fetching - links.Retrying,
        links.Parsing + links.Indexing + links.Indexed + links.NotIndexed,
        links.Indexed,
        links.Failed,
        links.Skipped);
}

public sealed record CrawlSitemapDto(bool Found, int Urls);

public sealed record CrawlResultDto(
    int PageId,
    string FinalUrl,
    string? Title,
    int? StatusCode,
    bool Indexed,
    string? NotIndexedReason,
    string MarkdownUrl,
    string ContentUrl)
{
    public static CrawlResultDto From(JobLinkFacts link) => new(
        link.Id,
        link.Url,
        link.Title,
        link.StatusCode,
        link.State == LinkState.Indexed,
        link.State == LinkState.NotIndexed ? LinkReasons.NotIndexed(link) : null,
        $"/api/v1/pages/{link.Id}/markdown",
        $"/api/v1/pages/{link.Id}/content");
}

public sealed record CrawlStatusDto(
    Guid Token,
    int JobId,
    string Mode,
    string Url,
    string Status,
    bool Done,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    CrawlCountsDto Counts,
    int? Limit,
    CrawlSitemapDto? Sitemap,
    CrawlResultDto? Result,
    string? Error)
{
    public static CrawlStatusDto From(CrawlJob job, CrawlStatus status, JobLinkSummary links, JobLinkFacts? pageLink) => new(
        job.Token,
        job.Id,
        job.Mode,
        job.SeedUrls.Count > 0 ? job.SeedUrls[0] : string.Empty,
        status.Word,
        status.Done,
        job.CreatedAt,
        job.StartedAt,
        job.CompletedAt,
        CrawlCountsDto.From(links),
        job.Settings.ShowsPageResult ? null : job.MaxUrls,
        SitemapOf(status.Sitemap),
        job.Settings.ShowsPageResult && status.Word == CrawlStatusService.Completed && pageLink is not null ? CrawlResultDto.From(pageLink) : null,
        status.Error);

    private static CrawlSitemapDto? SitemapOf(SitemapSeeding? sitemap) =>
        sitemap is { Seeded: true } ? new CrawlSitemapDto(sitemap.Urls > 0, sitemap.Urls) : null;
}
