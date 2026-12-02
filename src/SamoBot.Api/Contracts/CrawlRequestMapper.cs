using FluentResults;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Api.Contracts;

public static class CrawlRequestMapper
{
    public const string FieldKey = "field";
    public const string ModeField = "mode";
    public const string UrlField = "url";

    private sealed record Override(string Field, string? Range, Func<CrawlSettings, CrawlSettings> Apply);

    public static Result<NewCrawlJob> ToNewJob(CreateCrawlRequest request, string? owner, CrawlPresetOptions options, CrawlLimits limits)
    {
        var preset = options.Find(request.Mode);
        var overrides = Overrides(request, limits);
        var problems = UrlProblems(request.Url)
            .Concat(preset is null ? ModeProblems(options) : OverrideProblems(request.Mode.Trim(), preset, overrides))
            .ToList();
        if (preset is null || problems.Count > 0)
        {
            return Result.Fail<NewCrawlJob>(problems);
        }

        var settings = overrides.Aggregate(preset.Defaults, (current, change) => change.Apply(current));
        var mode = request.Mode.Trim().ToLowerInvariant();
        return Result.Ok(new NewCrawlJob(owner, [request.Url], request.UseJsRendering ?? false, mode, settings));
    }

    private static List<Override> Overrides(CreateCrawlRequest request, CrawlLimits limits) => new[]
    {
        Number(OverridableSettings.LinkLimit, request.LinkLimit, 1, limits.MaxLinkLimit, (settings, value) => settings with { MaxUrls = value }),
        Number(OverridableSettings.MaxDepth, request.MaxDepth, 0, limits.MaxDepth, (settings, value) => settings with { MaxDepth = value }),
        Flag(OverridableSettings.FollowExternalLinks, request.FollowExternalLinks, (settings, value) => settings with { FollowExternalLinks = value })
    }.OfType<Override>().ToList();

    private static Override? Number(string field, int? value, int min, int max, Func<CrawlSettings, int, CrawlSettings> apply) =>
        value is { } number ? new Override(field, RangeProblems.Of(field, number, min, max), settings => apply(settings, number)) : null;

    private static Override? Flag(string field, bool? value, Func<CrawlSettings, bool, CrawlSettings> apply) =>
        value is { } flag ? new Override(field, null, settings => apply(settings, flag)) : null;

    private static IEnumerable<IError> UrlProblems(string url) =>
        SeedUrlValidator.Validate([url]).Select(message => Problem(UrlField, message));

    private static IEnumerable<IError> ModeProblems(CrawlPresetOptions options) =>
        [Problem(ModeField, $"The mode must be one of: {string.Join(", ", options.Modes.Keys.Order())}.")];

    private static IEnumerable<IError> OverrideProblems(string mode, CrawlPreset preset, List<Override> overrides) =>
        overrides.SelectMany(change => ProblemsOf(mode, preset, change));

    private static IEnumerable<IError> ProblemsOf(string mode, CrawlPreset preset, Override change)
    {
        if (!preset.Overridable.Contains(change.Field))
        {
            yield return Problem(change.Field, $"The {change.Field} cannot be changed in the {mode} mode.");
        }
        else if (change.Range is not null)
        {
            yield return Problem(change.Field, change.Range);
        }
    }

    private static IError Problem(string field, string message) => new Error(message).WithMetadata(FieldKey, field);
}
