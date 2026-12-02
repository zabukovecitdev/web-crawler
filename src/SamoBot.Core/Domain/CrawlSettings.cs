namespace SamoBot.Core.Domain;

public sealed record CrawlSettings(
    int? MaxDepth,
    int? MaxUrls,
    bool FollowExternalLinks,
    bool SeedFromSitemap,
    RedirectScope RedirectScope);
