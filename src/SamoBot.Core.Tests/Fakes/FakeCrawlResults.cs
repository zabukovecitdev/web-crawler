using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeCrawlResults : ICrawlResults
{
    public CrawlProgress CurrentProgress { get; set; } = new();
    public List<StoredPage> Stored { get; } = [];
    public (int JobId, long AfterId, int Limit)? LastPages { get; private set; }
    public string? LastUrl { get; private set; }

    public Task<CrawlProgress> Progress(int jobId, CancellationToken ct) => Task.FromResult(CurrentProgress);

    public Task<IReadOnlyList<StoredPage>> Pages(int jobId, long afterId, int limit, CancellationToken ct)
    {
        LastPages = (jobId, afterId, limit);
        return Task.FromResult<IReadOnlyList<StoredPage>>(Stored.Where(page => page.Id > afterId).OrderBy(page => page.Id).Take(limit).ToList());
    }

    public Task<StoredPage?> Page(int jobId, string normalizedUrl, CancellationToken ct)
    {
        LastUrl = normalizedUrl;
        return Task.FromResult(Stored.FirstOrDefault(page => page.Url == normalizedUrl));
    }

    public static StoredPage Page(long id, string markdown = "# Hello", string? url = null) => new()
    {
        Id = id,
        Url = url ?? $"https://a.example/{id}",
        Title = $"Page {id}",
        StatusCode = 200,
        FetchedAt = TestData.Now,
        ContentHash = "hash",
        Markdown = markdown
    };
}
