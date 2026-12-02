using FluentResults;
using SamoBot.Core.Domain;

namespace SamoBot.Api.Contracts;

public static class CrawlRequestMapper
{
    public const string FieldKey = "field";
    public const int MaxLinkLimit = 10_000;
    public const int MaxMaxDepth = 10;

    public static Result<NewCrawlJob> ToNewJob(CreateCrawlRequest request, string? owner, CrawlPresets presets)
    {
        var preset = presets.Find(request.Mode);
        if (preset is null)
        {
            var names = string.Join(", ", presets.Modes.Keys.Order());
            return Result.Fail<NewCrawlJob>(Problem("mode", $"The mode must be one of: {names}."));
        }

        var problems = RangeProblems(request);
        if (problems.Count > 0)
        {
            return Result.Fail<NewCrawlJob>(problems);
        }

        var mode = request.Mode.Trim().ToLowerInvariant();
        return Result.Ok(new NewCrawlJob(owner, [request.Url], request.UseJsRendering ?? false, mode, Settings(preset, request)));
    }

    private static CrawlSettings Settings(CrawlPreset preset, CreateCrawlRequest request) => preset.ToSettings() with
    {
        MaxDepth = request.MaxDepth ?? preset.MaxDepth,
        MaxUrls = request.LinkLimit ?? preset.MaxUrls,
        FollowExternalLinks = request.FollowExternalLinks ?? preset.FollowExternalLinks
    };

    private static List<IError> RangeProblems(CreateCrawlRequest request)
    {
        var problems = new List<IError>();
        AddRangeProblem(problems, "linkLimit", request.LinkLimit, 1, MaxLinkLimit);
        AddRangeProblem(problems, "maxDepth", request.MaxDepth, 0, MaxMaxDepth);
        return problems;
    }

    private static void AddRangeProblem(List<IError> problems, string field, int? value, int min, int max)
    {
        if (value is { } number && (number < min || number > max))
        {
            problems.Add(Problem(field, $"The {field} must be between {min} and {max}."));
        }
    }

    private static Error Problem(string field, string message) => new Error(message).WithMetadata(FieldKey, field);
}
