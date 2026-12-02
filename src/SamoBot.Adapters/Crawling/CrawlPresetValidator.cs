using System.Text.RegularExpressions;
using Microsoft.Extensions.Options;
using SamoBot.Core.Domain;

namespace SamoBot.Adapters.Crawling;

public sealed partial class CrawlPresetValidator(IOptions<CrawlLimits> limits) : IValidateOptions<CrawlPresetOptions>
{
    public const int MaxNameLength = 64;
    public const int MaxRedirectsCeiling = 20;

    [GeneratedRegex("^[a-z0-9]+(-[a-z0-9]+)*$")]
    private static partial Regex Slug();

    public ValidateOptionsResult Validate(string? name, CrawlPresetOptions options)
    {
        var problems = options.Modes.SelectMany(mode => Check(mode.Key, mode.Value)).ToList();
        return problems.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(problems);
    }

    private IEnumerable<string> Check(string name, CrawlPreset preset) =>
        NameProblems(name)
            .Concat(RangeProblems(preset.Defaults))
            .Concat(EnumProblems(preset.Defaults))
            .Concat(OverridableProblems(preset))
            .Select(problem => $"{CrawlPresetOptions.SectionName}:Modes:{name}: {problem}");

    private static IEnumerable<string> NameProblems(string name)
    {
        if (name.Length > MaxNameLength || !Slug().IsMatch(name))
        {
            yield return $"The name must be a lower-case slug of 1 to {MaxNameLength} characters (a-z, 0-9 and single hyphens).";
        }

        if (string.Equals(name, CrawlPresetOptions.Custom, StringComparison.OrdinalIgnoreCase))
        {
            yield return $"The name '{CrawlPresetOptions.Custom}' is reserved for jobs created without a mode.";
        }
    }

    private IEnumerable<string> RangeProblems(CrawlSettings settings)
    {
        var limit = limits.Value;
        return new[]
        {
            OutOfRange("MaxDepth", settings.MaxDepth, 0, limit.MaxDepth),
            settings.MaxUrls < 1 ? $"MaxUrls must be at least 1; {nameof(CrawlLimits.MaxUrlsPerJob)} caps it." : null,
            OutOfRange("MaxRedirects", settings.MaxRedirects, 0, MaxRedirectsCeiling)
        }.OfType<string>();
    }

    private static string? OutOfRange(string field, int? value, int min, int max) =>
        value is { } number && (number < min || number > max) ? $"{field} must be between {min} and {max}." : null;

    private static IEnumerable<string> EnumProblems(CrawlSettings settings)
    {
        if (!Enum.IsDefined(settings.RedirectScope))
        {
            yield return $"RedirectScope must be one of: {string.Join(", ", Enum.GetNames<RedirectScope>())}.";
        }

        if (!Enum.IsDefined(settings.Result))
        {
            yield return $"Result must be one of: {string.Join(", ", Enum.GetNames<ResultKind>())}.";
        }
    }

    private static IEnumerable<string> OverridableProblems(CrawlPreset preset) =>
        preset.Overridable
            .Where(name => !OverridableSettings.All.Contains(name, StringComparer.OrdinalIgnoreCase))
            .Select(name => $"Overridable names '{name}', which is not a setting. Known: {string.Join(", ", OverridableSettings.All)}.");
}
