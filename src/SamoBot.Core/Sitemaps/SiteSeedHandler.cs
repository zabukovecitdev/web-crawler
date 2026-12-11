using SamoBot.Core.Common;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Sitemaps;

public sealed class SiteSeedHandler(
    RobotsGate robots,
    ISitemapSource source,
    ISiteSeedStore store,
    TimeProvider timeProvider) : IWorkHandler
{
    public static readonly TimeSpan Lease = TimeSpan.FromMinutes(10);

    public async Task<int> HandleBatch(CancellationToken ct)
    {
        var job = await store.ClaimSeeding(Lease, ct);
        if (job is null)
        {
            return 0;
        }

        var urls = job.Settings.SeedFromSitemap && job.MaxDepth > 0 && job.MaxPages > 1
            ? await Collect(job, ct)
            : [];
        await store.FinishSeeding(job, urls, ct);
        return 1;
    }

    private async Task<IReadOnlyList<NewUrl>> Collect(CrawlJob job, CancellationToken ct)
    {
        var host = new Uri(job.Url).Authority;
        var rules = await robots.RulesFor(host, ct);
        var walk = new SitemapWalk(job, host, rules, SitemapDiscovery.Seeds(rules, host));
        while (!walk.IsFull && walk.Downloads < SitemapLimits.MaxFilesPerHost && walk.Pending.TryDequeue(out var step))
        {
            await Visit(walk, step, ct);
        }

        return walk.Urls;
    }

    private async Task Visit(SitemapWalk walk, SitemapStep step, CancellationToken ct)
    {
        if (!walk.ShouldVisit(step.Url))
        {
            return;
        }

        var wait = await store.ReserveFetchSlot(walk.Host, ct);
        if (wait > TimeSpan.Zero)
        {
            await Task.Delay(wait < SitemapLimits.MaxFetchWait ? wait : SitemapLimits.MaxFetchWait, timeProvider, ct);
        }

        var download = await source.Download(step.Url, ct);
        walk.Downloaded();
        var parsed = download.IsSuccess ? SitemapParser.Parse(download.Content!, walk.Host) : null;
        if (parsed is not null)
        {
            walk.Accept(step, parsed);
        }
    }
}

internal sealed record SitemapStep(string Url, int Depth);

internal sealed class SitemapWalk
{
    private readonly CrawlJob _job;
    private readonly RobotsRules _rules;
    private readonly HashSet<string> _visited = new(StringComparer.Ordinal);
    private readonly HashSet<string> _seen;
    private readonly List<NewUrl> _urls = [];

    public SitemapWalk(CrawlJob job, string host, RobotsRules rules, IEnumerable<string> seeds)
    {
        _job = job;
        _rules = rules;
        _seen = new HashSet<string>(StringComparer.Ordinal) { job.Url };
        Host = host;
        foreach (var seed in seeds)
        {
            Pending.Enqueue(new SitemapStep(seed, 0));
        }
    }

    public string Host { get; }

    public Queue<SitemapStep> Pending { get; } = new();

    public int Downloads { get; private set; }

    public IReadOnlyList<NewUrl> Urls => _urls;

    public bool IsFull => _urls.Count >= _job.MaxPages - 1;

    public void Downloaded() => Downloads++;

    public bool ShouldVisit(string url) => _visited.Add(url) && IsAllowed(url);

    public void Accept(SitemapStep step, SitemapParseResult parsed)
    {
        if (parsed.Kind == SitemapKind.UrlSet)
        {
            Take(parsed.Entries);
            return;
        }

        if (step.Depth < SitemapLimits.MaxIndexDepth)
        {
            foreach (var child in parsed.Entries)
            {
                Pending.Enqueue(new SitemapStep(child.Loc, step.Depth + 1));
            }
        }
    }

    private void Take(IEnumerable<SitemapEntry> entries)
    {
        var fresh = entries.TakeWhile(_ => !IsFull).Where(entry => _seen.Add(entry.NormalizedLoc) && IsAllowed(entry.Loc));
        foreach (var entry in fresh)
        {
            _urls.Add(new NewUrl(_job.Id, entry.Loc, entry.NormalizedLoc, new Uri(entry.NormalizedLoc).Authority, 1));
        }
    }

    private bool IsAllowed(string url) =>
        Uri.TryCreate(url, UriKind.Absolute, out var uri) && _rules.IsAllowed(uri.PathAndQuery, RobotsGate.UserAgent);
}
