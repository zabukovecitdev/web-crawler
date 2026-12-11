namespace SamoBot.Core.Domain;

public enum CrawlScope
{
    Page,
    Site
}

public static class CrawlScopes
{
    public const string Page = "page";
    public const string Site = "site";

    public static string Name(this CrawlScope scope) => scope == CrawlScope.Site ? Site : Page;

    public static CrawlScope? Parse(string? name) => name?.Trim().ToLowerInvariant() switch
    {
        null or "" or Page => CrawlScope.Page,
        Site => CrawlScope.Site,
        _ => null
    };
}
