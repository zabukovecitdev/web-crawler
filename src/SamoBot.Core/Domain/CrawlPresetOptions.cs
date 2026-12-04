namespace SamoBot.Core.Domain;

public sealed class CrawlPresetOptions
{
    public const string SectionName = "Crawler";
    public const string Custom = "custom";

    public Dictionary<string, CrawlPreset> Modes { get; set; } = new(StringComparer.OrdinalIgnoreCase)
    {
        ["page"] = new CrawlPreset
        {
            Title = "Single page",
            Line = "Fetch one page and get it as Markdown.",
            Defaults = new CrawlSettings { MaxDepth = 0, RedirectScope = RedirectScope.AnyHost, Result = ResultKind.Page }
        },
        ["site"] = new CrawlPreset
        {
            Title = "Whole site",
            Line = "Index every page of one site, starting from its sitemap.",
            Defaults = new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant },
            Overridable = OverridableSettings.Set(OverridableSettings.MaxDepth, OverridableSettings.LinkLimit)
        },
        ["spider"] = new CrawlPreset
        {
            Title = "Spider",
            Line = "Follow links outward, up to a limit.",
            Defaults = new CrawlSettings { MaxDepth = 3, MaxUrls = 500, FollowExternalLinks = true },
            Overridable = OverridableSettings.Set(OverridableSettings.MaxDepth, OverridableSettings.LinkLimit, OverridableSettings.FollowExternalLinks)
        }
    };

    public CrawlPreset? Find(string? mode) =>
        mode is not null && Modes.TryGetValue(mode.Trim(), out var preset) ? preset : null;
}
