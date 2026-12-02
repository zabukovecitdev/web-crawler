using SamoBot.Core.Common;

namespace SamoBot.Core.Domain;

public abstract record CrawlOutcome
{
    public abstract UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now);

    protected static UrlUpdate Disable(ClaimedUrl url, string reason, NewUrl? newUrl = null) =>
        new(UrlStatus.Disabled, null, url.FailCount, reason, newUrl);
}

public sealed record Succeeded(TimeSpan RecrawlAfter) : CrawlOutcome
{
    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now) =>
        new(UrlStatus.Idle, now + RecrawlAfter, 0, null, null);
}

public sealed record RetryLater(string Reason, TimeSpan Delay) : CrawlOutcome
{
    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now) =>
        new(UrlStatus.Idle, now + Delay, url.FailCount + 1, Reason, null);
}

public sealed record Disabled(string Reason) : CrawlOutcome
{
    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now) =>
        Disable(url, Reason);
}

public sealed record Blocked : CrawlOutcome
{
    public const string Reason = "blocked-address";

    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now) =>
        Disable(url, Reason);
}

public sealed record Redirected(string TargetUrl) : CrawlOutcome
{
    public const string Reason = "redirect";
    private const string WwwPrefix = "www.";

    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now)
    {
        var target = ResolveTarget(url);
        return Disable(url, Reason, target) with { AllowedHost = HostToAllow(url, target) };
    }

    private static string? HostToAllow(ClaimedUrl url, NewUrl? target)
    {
        if (target is null || url.Depth != 0)
        {
            return null;
        }

        return url.RedirectScope switch
        {
            RedirectScope.AnyHost => target.Host,
            RedirectScope.WwwVariant when IsWwwVariant(url.Host, target.Host) => target.Host,
            _ => null
        };
    }

    private static bool IsWwwVariant(string host, string other) =>
        !string.Equals(host, other, StringComparison.OrdinalIgnoreCase)
        && string.Equals(WithoutWww(host), WithoutWww(other), StringComparison.OrdinalIgnoreCase);

    private static string WithoutWww(string host) => host.StartsWith(WwwPrefix, StringComparison.OrdinalIgnoreCase) ? host[WwwPrefix.Length..] : host;

    private NewUrl? ResolveTarget(ClaimedUrl url)
    {
        if (!Uri.TryCreate(new Uri(url.Url), TargetUrl, out var target) || !IsWeb(target))
        {
            return null;
        }

        if (!UrlNormalizer.TryClean(target.AbsoluteUri, out var normalized) || normalized is null)
        {
            return null;
        }

        return new NewUrl(url.CrawlJobId, target.AbsoluteUri, normalized.AbsoluteUri, normalized.Authority, url.Depth);
    }

    private static bool IsWeb(Uri uri) => uri.Scheme is "http" or "https";
}
