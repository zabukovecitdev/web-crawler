namespace SamoBot.Core.Domain;

public sealed class CrawlPreset
{
    public int? MaxDepth { get; set; }
    public int? MaxUrls { get; set; }
    public bool FollowExternalLinks { get; set; }
    public bool SeedFromSitemap { get; set; }
    public RedirectScope RedirectScope { get; set; } = RedirectScope.SameHost;

    public CrawlSettings ToSettings() => new(MaxDepth, MaxUrls, FollowExternalLinks, SeedFromSitemap, RedirectScope);
}
