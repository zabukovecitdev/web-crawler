namespace SamoBot.Core.Domain;

public sealed record PageContent
{
    public required string Url { get; init; }
    public required string NormalizedUrl { get; init; }
    public string? CanonicalUrl { get; init; }
    public string Title { get; init; } = string.Empty;
    public string Description { get; init; } = string.Empty;
    public string Language { get; init; } = string.Empty;
    public required int StatusCode { get; init; }
    public required string Markdown { get; init; }
    public required string ContentHash { get; init; }
    public bool Truncated { get; init; }
}

public sealed record CrawledPage(int StatusCode, PageContent? Content, string? SkipReason, IReadOnlyList<NewUrl> Links)
{
    public static CrawledPage Without(int statusCode, string? skipReason = null) => new(statusCode, null, skipReason, []);
}

public sealed record StoredPage
{
    public required long Id { get; init; }
    public required string Url { get; init; }
    public string? CanonicalUrl { get; init; }
    public string Title { get; init; } = string.Empty;
    public string Description { get; init; } = string.Empty;
    public string Language { get; init; } = string.Empty;
    public int StatusCode { get; init; }
    public DateTimeOffset FetchedAt { get; init; }
    public string ContentHash { get; init; } = string.Empty;
    public bool Truncated { get; init; }
    public string Markdown { get; init; } = string.Empty;
}

public sealed record CrawlProgress
{
    public int Discovered { get; init; }
    public int Queued { get; init; }
    public int Fetched { get; init; }
    public int Pages { get; init; }
    public int Failed { get; init; }
    public IReadOnlyDictionary<string, int> ExcludedBy { get; init; } = new Dictionary<string, int>();
    public string? LastReason { get; init; }
    public int? LastStatusCode { get; init; }

    public int Excluded => ExcludedBy.Values.Sum();
}
