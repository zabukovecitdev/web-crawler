namespace SamoBot.Core.Domain;

public sealed class CrawlPresets
{
    public const string Custom = "custom";

    public int MaxUrlsPerJob { get; set; } = 50_000;

    public Dictionary<string, CrawlPreset> Modes { get; set; } = new(StringComparer.OrdinalIgnoreCase)
    {
        ["page"] = new CrawlPreset { MaxDepth = 0, MaxUrls = 6, RedirectScope = RedirectScope.AnyHost },
        ["site"] = new CrawlPreset { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant },
        ["spider"] = new CrawlPreset { MaxDepth = 3, MaxUrls = 500, FollowExternalLinks = true }
    };

    public CrawlSettings WithCap(CrawlSettings settings) => settings with { MaxUrls = settings.MaxUrls ?? MaxUrlsPerJob };

    public CrawlPreset? Find(string? mode) =>
        mode is not null && Modes.TryGetValue(mode.Trim(), out var preset) ? preset : null;
}
