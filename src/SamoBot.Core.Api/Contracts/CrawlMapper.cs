using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Api.Contracts;

public static class CrawlMapper
{
    public const string BasePath = "/v1/crawls";

    public static CrawlDto ToDto(CrawlView view)
    {
        var job = view.Job;
        var self = $"{BasePath}/{job.Token}";
        return new CrawlDto(
            job.Token,
            job.Status.Word(),
            job.Status.IsDone(),
            job.ConversationId,
            job.Url,
            job.Scope.Name(),
            job.MaxPages,
            job.MaxDepth,
            ToDto(view.Progress),
            view.Error,
            job.CreatedAt,
            job.StartedAt,
            job.CompletedAt,
            job.ExpiresAt,
            new CrawlLinks(self, $"{self}/content"));
    }

    public static ContentDto ToDto(ContentPage page) => new(
        page.Crawl.Job.Token,
        page.Crawl.Job.Status.Word(),
        page.Crawl.Job.Status.IsDone(),
        page.Crawl.Progress.Pages,
        page.Pages.Select(ToDto).ToList(),
        page.NextCursor);

    private static ProgressDto ToDto(CrawlProgress progress) => new(
        progress.Discovered,
        progress.Queued,
        progress.Fetched,
        progress.Pages,
        progress.Failed,
        progress.Excluded,
        progress.ExcludedBy);

    private static PageDto ToDto(StoredPage page) => new(
        page.Url,
        page.CanonicalUrl,
        page.Title,
        page.Description,
        page.Language,
        page.StatusCode,
        page.FetchedAt,
        page.ContentHash,
        page.Truncated,
        page.Markdown);
}
