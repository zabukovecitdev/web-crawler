namespace SamoBot.Core.Domain;

public sealed record CrawlSettings
{
    public int? MaxDepth { get; init; }
    public int? MaxUrls { get; init; }
    public int MaxRedirects { get; init; } = 5;
    public bool FollowExternalLinks { get; init; }
    public bool SeedFromSitemap { get; init; }
    public RedirectScope RedirectScope { get; init; } = RedirectScope.SameHost;
    public ResultKind Result { get; init; } = ResultKind.Progress;
}
