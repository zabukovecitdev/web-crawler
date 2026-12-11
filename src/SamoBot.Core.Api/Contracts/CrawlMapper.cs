using SamoBot.Core.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Api.Contracts;

public static class CrawlMapper
{
    public const string BasePath = "/v1/crawls";

    public static CrawlRequest ToRequest(this StartCrawlBody body) =>
        new(body.ConversationId, body.Url, body.Scope, body.MaxPages, body.MaxDepth);

    public static CrawlListDto ToDto(JobList list) => new(list.Jobs.Select(ToSummary).ToList(), list.NextCursor);

    public static CrawlDto ToDto(CrawlView view)
    {
        var job = view.Job;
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
            Links(job.Token));
    }

    public static ContentDto ToDto(ContentPage page) => new(
        page.Crawl.Job.Token,
        page.Crawl.Job.Status.Word(),
        page.Crawl.Job.Status.IsDone(),
        page.Crawl.Progress.Pages,
        page.Pages.Select(ToDto).ToList(),
        page.NextCursor);

    private static CrawlSummaryDto ToSummary(CrawlJob job) => new(
        job.Token,
        job.Status.Word(),
        job.Status.IsDone(),
        job.ConversationId,
        job.Url,
        job.Scope.Name(),
        job.MaxPages,
        job.MaxDepth,
        job.Error,
        job.CreatedAt,
        job.CompletedAt,
        Links(job.Token));

    private static CrawlLinks Links(Guid token)
    {
        var self = $"{BasePath}/{token}";
        return new CrawlLinks(self, $"{self}/content");
    }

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
