namespace SamoBot.Core.Domain;

public sealed record CrawlRequest(string? ConversationId, string? Url, string? Scope, int? MaxPages, int? MaxDepth);

public sealed record CrawlRequestSpec(
    string ConversationId,
    string Url,
    CrawlScope Scope,
    int MaxPages,
    int MaxDepth,
    string IdempotencyKey,
    string RequestHash)
{
    public CrawlSettings Settings => Scope == CrawlScope.Site
        ? new CrawlSettings { MaxDepth = MaxDepth, MaxUrls = MaxPages, SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant }
        : new CrawlSettings { MaxDepth = 0, MaxUrls = MaxPages + new CrawlSettings().MaxRedirects, RedirectScope = RedirectScope.AnyHost };
}
