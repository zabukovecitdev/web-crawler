using FluentResults;
using SamoBot.Core.Domain;

namespace SamoBot.Api.Contracts;

public static class CrawlRequestMapper
{
    public const string FieldKey = "field";
    public const int DefaultLinkLimit = 500;
    public const int MaxLinkLimit = 10_000;
    public const int DefaultMaxDepth = 3;
    public const int MaxMaxDepth = 10;

    public static string ModeName(CrawlMode mode) => mode.ToString().ToLowerInvariant();

    public static Result<NewCrawlJob> ToNewJob(CreateCrawlRequest request, string? owner, int siteMaxUrls)
    {
        var mode = ParseMode(request.Mode);
        if (mode is null)
        {
            return Result.Fail<NewCrawlJob>(Problem("mode", "The mode must be page, site or spider."));
        }

        var problems = mode == CrawlMode.Spider ? SpiderProblems(request) : OtherProblems(request);
        if (problems.Count > 0)
        {
            return Result.Fail<NewCrawlJob>(problems);
        }

        return Result.Ok(NewJob(request, owner, mode.Value, siteMaxUrls));
    }

    private static NewCrawlJob NewJob(CreateCrawlRequest request, string? owner, CrawlMode mode, int siteMaxUrls) => mode switch
    {
        CrawlMode.Spider => new NewCrawlJob(
            owner, [request.Url], request.MaxDepth ?? DefaultMaxDepth, request.LinkLimit ?? DefaultLinkLimit, request.UseJsRendering ?? false, mode),
        CrawlMode.Site => new NewCrawlJob(owner, [request.Url], null, siteMaxUrls, request.UseJsRendering ?? false, mode),
        _ => new NewCrawlJob(owner, [request.Url], null, null, request.UseJsRendering ?? false, mode)
    };

    private static CrawlMode? ParseMode(string? text) => text?.ToLowerInvariant() switch
    {
        "page" => CrawlMode.Page,
        "site" => CrawlMode.Site,
        "spider" => CrawlMode.Spider,
        _ => null
    };

    private static List<IError> SpiderProblems(CreateCrawlRequest request)
    {
        var problems = new List<IError>();
        AddRangeProblem(problems, "linkLimit", request.LinkLimit, MaxLinkLimit);
        AddRangeProblem(problems, "maxDepth", request.MaxDepth, MaxMaxDepth);
        return problems;
    }

    private static void AddRangeProblem(List<IError> problems, string field, int? value, int max)
    {
        if (value is { } number && (number < 1 || number > max))
        {
            problems.Add(Problem(field, $"The {field} must be between 1 and {max}."));
        }
    }

    private static List<IError> OtherProblems(CreateCrawlRequest request)
    {
        var problems = new List<IError>();
        if (request.LinkLimit is not null)
        {
            problems.Add(Problem("linkLimit", "The linkLimit applies to the spider mode only."));
        }

        if (request.MaxDepth is not null)
        {
            problems.Add(Problem("maxDepth", "The maxDepth applies to the spider mode only."));
        }

        return problems;
    }

    private static IError Problem(string field, string message) => new Error(message).WithMetadata(FieldKey, field);
}
