using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Jobs;

public sealed class CrawlService(
    ICrawlJobRepository jobs,
    ICrawlResults results,
    CrawlLimits limits,
    TimeProvider timeProvider)
{
    public const int DefaultPageLimit = 20;
    public const int MaxPageLimit = 100;
    public const int MaxResponseChars = 4 * 1024 * 1024;
    public static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(25);
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(1);

    public async Task<StartResult> Start(CrawlRequest request, string owner, CancellationToken ct)
    {
        var (spec, errors) = CrawlRequestValidator.Validate(request, limits);
        if (spec is null)
        {
            return StartResult.Invalid(errors);
        }

        var existing = await jobs.FindByKey(spec.IdempotencyKey, ct);
        if (existing is not null && !IsRetry(existing.Status))
        {
            var kind = existing.RequestHash == spec.RequestHash ? StartKind.Replayed : StartKind.Conflict;
            return new StartResult(kind, await View(existing, ct));
        }

        return await Create(spec, existing, owner, ct);
    }

    public async Task<CrawlView?> Status(Guid token, TimeSpan wait, CancellationToken ct)
    {
        var deadline = timeProvider.GetUtcNow() + (wait < MaxWait ? wait : MaxWait);
        var job = await jobs.FindByToken(token, ct);
        while (job is not null && !job.Status.IsDone() && timeProvider.GetUtcNow() + PollInterval <= deadline)
        {
            await Task.Delay(PollInterval, timeProvider, ct);
            job = await jobs.FindByToken(token, ct);
        }

        return job is null ? null : await View(job, ct);
    }

    public async Task<ContentPage?> Content(ContentRequest request, CancellationToken ct)
    {
        var job = await jobs.FindByToken(request.Token, ct);
        if (job is null)
        {
            return null;
        }

        var view = await View(job, ct);
        if (request.Url is not null)
        {
            return await SinglePage(view, request, ct);
        }

        return ContentCursor.TryDecode(request.Cursor, out var afterId)
            ? await PageAfter(view, afterId, request, ct)
            : new ContentPage(view, [], null, CursorInvalid: true);
    }

    public async Task<JobList> List(string owner, string? cursor, int? limit, CancellationToken ct)
    {
        if (!ContentCursor.TryDecode(cursor, out var beforeId))
        {
            return new JobList([], null, CursorInvalid: true);
        }

        var size = Math.Clamp(limit ?? DefaultPageLimit, 1, MaxPageLimit);
        var rows = await jobs.List(owner, beforeId, size + 1, ct);
        var page = rows.Take(size).ToList();
        return new JobList(page, rows.Count > size ? ContentCursor.Encode(page[^1].Id) : null);
    }

    public async Task<CrawlView?> Cancel(Guid token, CancellationToken ct)
    {
        var job = await jobs.FindByToken(token, ct);
        if (job is null)
        {
            return null;
        }

        if (job.Cancel(timeProvider.GetUtcNow()))
        {
            await jobs.Cancel(job, ct);
        }

        return await View(job, ct);
    }

    private async Task<StartResult> Create(CrawlRequestSpec spec, CrawlJob? previous, string owner, CancellationToken ct)
    {
        if (await jobs.CountActive(owner, ct) >= limits.MaxActiveJobsPerClient)
        {
            return new StartResult(StartKind.TooManyActive);
        }

        if (previous is not null)
        {
            await jobs.Retire(previous.Id, ct);
        }

        var job = CrawlJob.Create(spec, owner, timeProvider.GetUtcNow(), limits.Retention);
        var stored = await jobs.InsertOrGet(job, ct);
        var kind = stored.Token == job.Token ? StartKind.Created : StartKind.Replayed;
        return new StartResult(kind, await View(stored, ct));
    }

    private async Task<ContentPage> SinglePage(CrawlView view, ContentRequest request, CancellationToken ct)
    {
        var normalized = UrlNormalizer.TryClean(request.Url!.Trim(), out var clean) && clean is not null ? clean.AbsoluteUri : request.Url;
        var page = await results.Page(view.Job.Id, normalized, ct);
        return new ContentPage(view, page is null ? [] : [Trim(page, MaxChars(request))], null);
    }

    private async Task<ContentPage> PageAfter(CrawlView view, long afterId, ContentRequest request, CancellationToken ct)
    {
        var limit = Math.Clamp(request.Limit ?? DefaultPageLimit, 1, MaxPageLimit);
        var rows = await results.Pages(view.Job.Id, afterId, limit, ct);
        var pages = Budget(rows, MaxChars(request));
        var more = pages.Count < rows.Count || rows.Count == limit || !view.Job.Status.IsDone();
        var last = pages.Count > 0 ? pages[^1].Id : afterId;
        return new ContentPage(view, pages, more ? ContentCursor.Encode(Math.Max(last, 0)) : null);
    }

    private static List<StoredPage> Budget(IReadOnlyList<StoredPage> rows, int maxChars)
    {
        var pages = new List<StoredPage>();
        var used = 0;
        foreach (var row in rows)
        {
            if (pages.Count > 0 && used + row.Markdown.Length > MaxResponseChars)
            {
                break;
            }

            var page = Trim(row, maxChars);
            used += page.Markdown.Length;
            pages.Add(page);
        }

        return pages;
    }

    private static StoredPage Trim(StoredPage page, int maxChars)
    {
        if (page.Markdown.Length <= maxChars)
        {
            return page;
        }

        var cut = char.IsHighSurrogate(page.Markdown[maxChars - 1]) ? maxChars - 1 : maxChars;
        return page with { Markdown = page.Markdown[..cut], Truncated = true };
    }

    private static int MaxChars(ContentRequest request) => Math.Clamp(request.MaxChars ?? MaxResponseChars, 1, MaxResponseChars);

    private async Task<CrawlView> View(CrawlJob job, CancellationToken ct)
    {
        var progress = await results.Progress(job.Id, ct);
        return new CrawlView(job, progress, CrawlFailures.Describe(job, progress));
    }

    private static bool IsRetry(CrawlJobStatus status) => status is CrawlJobStatus.Failed or CrawlJobStatus.Cancelled;
}
