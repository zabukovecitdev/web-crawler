namespace SamoBot.Core.Domain;

public sealed class CrawlJob
{
    public int Id { get; init; }
    public Guid Token { get; init; }
    public string Owner { get; init; } = string.Empty;
    public string ConversationId { get; init; } = string.Empty;
    public string IdempotencyKey { get; init; } = string.Empty;
    public string RequestHash { get; init; } = string.Empty;
    public string Url { get; init; } = string.Empty;
    public CrawlScope Scope { get; init; }
    public int MaxPages { get; init; }
    public int MaxDepth { get; init; }
    public CrawlSettings Settings { get; init; } = new();
    public IReadOnlyList<string> AllowedHosts { get; init; } = [];
    public int? SitemapUrlCount { get; init; }
    public DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset ExpiresAt { get; init; }

    public CrawlJobStatus Status { get; private set; }
    public string? Error { get; init; }
    public DateTimeOffset UpdatedAt { get; private set; }
    public DateTimeOffset? StartedAt { get; private set; }
    public DateTimeOffset? CompletedAt { get; private set; }

    public static CrawlJob Create(CrawlRequestSpec spec, string owner, DateTimeOffset now, TimeSpan retention)
    {
        var host = new Uri(spec.Url).Authority;
        var seeding = spec.Scope == CrawlScope.Site;
        return new CrawlJob
        {
            Token = Guid.CreateVersion7(now),
            Owner = owner,
            ConversationId = spec.ConversationId,
            IdempotencyKey = spec.IdempotencyKey,
            RequestHash = spec.RequestHash,
            Url = spec.Url,
            Scope = spec.Scope,
            MaxPages = spec.MaxPages,
            MaxDepth = spec.MaxDepth,
            Settings = spec.Settings,
            AllowedHosts = [host],
            CreatedAt = now,
            ExpiresAt = now + retention,
            Status = seeding ? CrawlJobStatus.Seeding : CrawlJobStatus.Running,
            UpdatedAt = now,
            StartedAt = seeding ? null : now
        };
    }

    public NewUrl Seed() => new(Id, Url, Url, new Uri(Url).Authority, 0, IsSeed: true);

    public bool Cancel(DateTimeOffset now)
    {
        if (Status.IsDone())
        {
            return false;
        }

        Status = CrawlJobStatus.Cancelled;
        CompletedAt = now;
        UpdatedAt = now;
        return true;
    }
}
