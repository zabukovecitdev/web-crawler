using FluentResults;
using SamoBot.Core.Common;

namespace SamoBot.Core.Domain;

public sealed class CrawlJob
{
    public int Id { get; init; }
    public string? OwnerUserId { get; init; }
    public IReadOnlyList<string> SeedUrls { get; init; } = [];
    public IReadOnlyList<string> AllowedHosts { get; init; } = [];
    public int? MaxDepth { get; init; }
    public int? MaxUrls { get; init; }
    public bool UseJsRendering { get; init; }
    public CrawlMode Mode { get; init; } = CrawlMode.Spider;
    public bool FollowExternalLinks { get; init; }
    public bool SeedFromSitemap { get; init; }
    public RedirectScope RedirectScope { get; init; } = RedirectScope.SameHost;
    public Guid Token { get; init; }
    public DateTimeOffset? SitemapSeededAt { get; init; }
    public int? SitemapUrlCount { get; init; }
    public DateTimeOffset CreatedAt { get; init; }

    public CrawlSettings Settings => new(MaxDepth, MaxUrls, FollowExternalLinks, SeedFromSitemap, RedirectScope);

    public CrawlJobStatus Status { get; private set; } = CrawlJobStatus.Pending;
    public DateTimeOffset UpdatedAt { get; private set; }
    public DateTimeOffset? StartedAt { get; private set; }
    public DateTimeOffset? CompletedAt { get; private set; }

    public static Result<CrawlJob> Create(NewCrawlJob request, DateTimeOffset now)
    {
        var seeds = request.SeedUrls.Where(seed => !string.IsNullOrWhiteSpace(seed)).ToList();
        var hosts = seeds.Select(HostOf).OfType<string>().Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        if (hosts.Count == 0)
        {
            return Result.Fail("At least one valid seed URL is required.");
        }

        var scope = CrawlModeRules.For(request.Mode, request.MaxDepth, request.MaxUrls);
        return Result.Ok(new CrawlJob
        {
            OwnerUserId = request.OwnerUserId,
            SeedUrls = seeds,
            AllowedHosts = hosts,
            MaxDepth = scope.Settings.MaxDepth,
            MaxUrls = scope.Settings.MaxUrls,
            UseJsRendering = request.UseJsRendering,
            Mode = scope.Mode,
            FollowExternalLinks = scope.Settings.FollowExternalLinks,
            SeedFromSitemap = scope.Settings.SeedFromSitemap,
            RedirectScope = scope.Settings.RedirectScope,
            Token = Guid.NewGuid(),
            CreatedAt = now,
            UpdatedAt = now
        });
    }

    public IReadOnlyList<NewUrl> ToSeedUrls() =>
        SeedUrls
            .Select(seed => UrlNormalizer.TryClean(seed, out var clean) ? clean : null)
            .OfType<Uri>()
            .Select(clean => new NewUrl(Id, clean.AbsoluteUri, clean.AbsoluteUri, clean.Authority, 0))
            .DistinctBy(seed => seed.NormalizedUrl)
            .ToList();

    public Result Start(DateTimeOffset now)
    {
        var result = Transition(Status is CrawlJobStatus.Pending or CrawlJobStatus.Paused, CrawlJobStatus.Running, now);
        if (result.IsSuccess)
        {
            StartedAt ??= now;
        }

        return result;
    }

    public Result Reprocess(DateTimeOffset now)
    {
        var result = Transition(Status is CrawlJobStatus.Completed, CrawlJobStatus.Running, now);
        if (result.IsSuccess)
        {
            CompletedAt = null;
        }

        return result;
    }

    public Result Pause(DateTimeOffset now) =>
        Transition(Status is CrawlJobStatus.Running, CrawlJobStatus.Paused, now);

    public Result Cancel(DateTimeOffset now)
    {
        var result = Transition(Status is not CrawlJobStatus.Completed, CrawlJobStatus.Cancelled, now);
        if (result.IsSuccess)
        {
            CompletedAt = now;
        }

        return result;
    }

    public Result Reopen(DateTimeOffset now, bool wholeJob)
    {
        if (Status is CrawlJobStatus.Draft or CrawlJobStatus.Pending)
        {
            return Result.Fail("The crawl has not started yet.");
        }

        if (Status is CrawlJobStatus.Cancelled && !wholeJob)
        {
            return Result.Fail("This crawl was cancelled. Start a new crawl for this link, or recrawl the whole job.");
        }

        if (Status is not (CrawlJobStatus.Running or CrawlJobStatus.Paused))
        {
            Status = CrawlJobStatus.Running;
            CompletedAt = null;
        }

        UpdatedAt = now;
        return Result.Ok();
    }

    public void Complete(DateTimeOffset now)
    {
        Status = CrawlJobStatus.Completed;
        CompletedAt = now;
        UpdatedAt = now;
    }

    private static string? HostOf(string seed) => UrlNormalizer.TryClean(seed, out var clean) ? clean!.Authority : null;

    private Result Transition(bool isAllowed, CrawlJobStatus target, DateTimeOffset now)
    {
        if (!isAllowed)
        {
            return Result.Fail($"A job in status {Status} cannot change to {target}.");
        }

        Status = target;
        UpdatedAt = now;
        return Result.Ok();
    }
}
