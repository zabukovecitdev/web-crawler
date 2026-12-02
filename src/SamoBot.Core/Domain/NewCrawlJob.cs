namespace SamoBot.Core.Domain;

public sealed record NewCrawlJob(
    string? OwnerUserId,
    IReadOnlyList<string> SeedUrls,
    bool UseJsRendering,
    string Mode,
    CrawlSettings Settings)
{
    public static NewCrawlJob Custom(string? ownerUserId, IReadOnlyList<string> seedUrls, int? maxDepth, int? maxUrls, bool useJsRendering) =>
        new(ownerUserId, seedUrls, useJsRendering, CrawlPresets.Custom, new CrawlSettings(maxDepth, maxUrls, false, false, RedirectScope.SameHost));
}
