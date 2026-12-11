using SamoBot.Core.Domain;

namespace SamoBot.Core.Jobs;

public static class CrawlFailures
{
    public static string? Describe(CrawlJob job, CrawlProgress progress)
    {
        if (job.Status != CrawlJobStatus.Failed)
        {
            return job.Error;
        }

        return job.Error ?? Reason(progress.LastReason, progress.LastStatusCode);
    }

    private const string HttpPrefix = "http-";

    private static string Reason(string? reason, int? statusCode) => reason switch
    {
        "robots" => "robots.txt does not allow SamoBot to fetch this page.",
        "blocked-address" => "The URL resolves to a private or reserved network address.",
        "redirect-rejected" => "The page redirects somewhere SamoBot will not follow.",
        "max-failures" => "The page could not be fetched after several attempts.",
        "noindex" => "The page asks not to be indexed (noindex).",
        "noarchive" => "The page asks not to be stored (noarchive).",
        "canonical-elsewhere" => "The page names another URL as its canonical copy.",
        "not-text" => "The page is not HTML, Markdown or plain text.",
        "empty" => "The page returned an empty body.",
        not null when reason.StartsWith(HttpPrefix, StringComparison.Ordinal) => $"The server answered HTTP {reason[HttpPrefix.Length..]}.",
        _ => statusCode is > 0 ? $"The server answered HTTP {statusCode}." : "No content could be fetched for this URL."
    };
}
