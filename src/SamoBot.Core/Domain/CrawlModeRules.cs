namespace SamoBot.Core.Domain;

public sealed record CrawlScope(CrawlMode Mode, CrawlSettings Settings);

public static class CrawlModeRules
{
    public const int PageMaxUrls = 6;

    public static CrawlScope For(CrawlMode? mode, int? maxDepth, int? maxUrls) => mode switch
    {
        CrawlMode.Page => new CrawlScope(CrawlMode.Page, new CrawlSettings(0, PageMaxUrls, false, false, RedirectScope.AnyHost)),
        CrawlMode.Site => new CrawlScope(CrawlMode.Site, new CrawlSettings(null, maxUrls, false, true, RedirectScope.WwwVariant)),
        CrawlMode.Spider => new CrawlScope(CrawlMode.Spider, new CrawlSettings(maxDepth, maxUrls, true, false, RedirectScope.SameHost)),
        _ => new CrawlScope(CrawlMode.Spider, new CrawlSettings(maxDepth, maxUrls, false, false, RedirectScope.SameHost))
    };
}
