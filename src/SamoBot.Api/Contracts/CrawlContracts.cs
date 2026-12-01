namespace SamoBot.Api.Contracts;

public sealed class CreateCrawlRequest
{
    public string Mode { get; set; } = string.Empty;
    public string Url { get; set; } = string.Empty;
    public bool? UseJsRendering { get; set; }
    public int? LinkLimit { get; set; }
    public int? MaxDepth { get; set; }
}

public sealed record CrawlStartedDto(Guid Token, int JobId, string Mode, string Status, string StatusUrl);

public sealed record CrawlCountsDto(int Discovered, int Fetched, int Stored, int Indexed, int Failed, int Skipped);

public sealed record CrawlSitemapDto(bool Found, int Urls);

public sealed record CrawlResultDto(
    int PageId,
    string FinalUrl,
    string? Title,
    int? StatusCode,
    bool Indexed,
    string? NotIndexedReason,
    string MarkdownUrl,
    string ContentUrl);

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
    string? Error);
