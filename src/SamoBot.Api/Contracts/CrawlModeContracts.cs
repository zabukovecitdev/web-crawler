using SamoBot.Core.Domain;

namespace SamoBot.Api.Contracts;

public sealed record CrawlSettingsDto(
    int? MaxDepth,
    int? MaxUrls,
    int MaxRedirects,
    bool FollowExternalLinks,
    bool SeedFromSitemap,
    string RedirectScope,
    string Result)
{
    public static CrawlSettingsDto From(CrawlSettings settings) => new(
        settings.MaxDepth,
        settings.MaxUrls,
        settings.MaxRedirects,
        settings.FollowExternalLinks,
        settings.SeedFromSitemap,
        settings.RedirectScope.ToString().ToLowerInvariant(),
        settings.Result.ToString().ToLowerInvariant());
}

public sealed record CrawlLimitsDto(int MaxUrlsPerJob, int MaxLinkLimit, int MaxDepth)
{
    public static CrawlLimitsDto From(CrawlLimits limits) => new(limits.MaxUrlsPerJob, limits.MaxLinkLimit, limits.MaxDepth);
}

public sealed record CrawlModeDto(string Name, string Title, string Line, CrawlSettingsDto Settings, IReadOnlyList<string> Overridable)
{
    public static CrawlModeDto From(string name, CrawlPreset preset) => new(
        name,
        string.IsNullOrWhiteSpace(preset.Title) ? name : preset.Title,
        preset.Line,
        CrawlSettingsDto.From(preset.Defaults),
        OverridableSettings.All.Where(preset.Overridable.Contains).ToList());
}

public sealed record CrawlModesDto(CrawlLimitsDto Limits, IReadOnlyList<CrawlModeDto> Modes)
{
    public static CrawlModesDto From(CrawlPresetOptions presets, CrawlLimits limits) => new(
        CrawlLimitsDto.From(limits),
        presets.Modes.Select(mode => CrawlModeDto.From(mode.Key, mode.Value)).ToList());
}
