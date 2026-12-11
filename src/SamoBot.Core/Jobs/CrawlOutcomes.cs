using SamoBot.Core.Domain;

namespace SamoBot.Core.Jobs;

public enum StartKind
{
    Created,
    Replayed,
    Invalid,
    Conflict,
    TooManyActive
}

public sealed record StartResult(StartKind Kind, CrawlView? Crawl = null, IReadOnlyDictionary<string, string>? Errors = null)
{
    public static StartResult Invalid(IReadOnlyDictionary<string, string> errors) => new(StartKind.Invalid, Errors: errors);
}

public sealed record CrawlView(CrawlJob Job, CrawlProgress Progress, string? Error);

public sealed record ContentRequest(Guid Token, string? Cursor, int? Limit, string? Url, int? MaxChars);

public sealed record ContentPage(CrawlView Crawl, IReadOnlyList<StoredPage> Pages, string? NextCursor, bool CursorInvalid = false);

public sealed record JobList(IReadOnlyList<CrawlJob> Jobs, string? NextCursor, bool CursorInvalid = false);
