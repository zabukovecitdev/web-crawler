namespace SamoBot.Core.Contracts;

public sealed record StartCrawlBody(string? ConversationId, string? Url, string? Scope, int? MaxPages, int? MaxDepth);

public sealed record ProgressDto(
    int Discovered,
    int Queued,
    int Fetched,
    int Pages,
    int Failed,
    int Excluded,
    IReadOnlyDictionary<string, int> ExcludedBy);

public sealed record CrawlLinks(string Self, string Content);

public sealed record CrawlDto(
    Guid Id,
    string Status,
    bool Done,
    string ConversationId,
    string Url,
    string Scope,
    int MaxPages,
    int MaxDepth,
    ProgressDto Progress,
    string? Error,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    DateTimeOffset ExpiresAt,
    CrawlLinks Links);

public sealed record PageDto(
    string Url,
    string? CanonicalUrl,
    string Title,
    string Description,
    string Language,
    int StatusCode,
    DateTimeOffset FetchedAt,
    string ContentHash,
    bool Truncated,
    string Markdown);

public sealed record ContentDto(Guid Id, string Status, bool Done, int Pages, IReadOnlyList<PageDto> Items, string? NextCursor);

public sealed record CrawlSummaryDto(
    Guid Id,
    string Status,
    bool Done,
    string ConversationId,
    string Url,
    string Scope,
    int MaxPages,
    int MaxDepth,
    string? Error,
    DateTimeOffset CreatedAt,
    DateTimeOffset? CompletedAt,
    CrawlLinks Links);

public sealed record CrawlListDto(IReadOnlyList<CrawlSummaryDto> Items, string? NextCursor);
