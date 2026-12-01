namespace SamoBot.Core.Domain;

public sealed record CrawlScope(CrawlMode Mode, int? MaxDepth, int? MaxUrls, bool FollowExternalLinks);

public static class CrawlModeRules
{
    public const int PageMaxUrls = 6;

    public static CrawlScope For(CrawlMode? mode, int? maxDepth, int? maxUrls) => mode switch
    {
        CrawlMode.Page => new CrawlScope(CrawlMode.Page, 0, PageMaxUrls, false),
        CrawlMode.Site => new CrawlScope(CrawlMode.Site, null, maxUrls, false),
        CrawlMode.Spider => new CrawlScope(CrawlMode.Spider, maxDepth, maxUrls, true),
        _ => new CrawlScope(CrawlMode.Spider, maxDepth, maxUrls, false)
    };
}
