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
    public const string Rejected = "redirect-rejected";

    public override UrlUpdate ToUpdate(ClaimedUrl url, DateTimeOffset now)
    {
        var target = ResolveTarget(url);
        if (target is null)
        {
            return Disable(url, Rejected);
        }

        return Disable(url, Reason, target) with { AllowedHost = HostToAllow(url, target) };
    }

    private static string? HostToAllow(ClaimedUrl url, NewUrl target)
    {
        var otherHost = !string.Equals(url.Host, target.Host, StringComparison.OrdinalIgnoreCase);
        return url.IsSeed && otherHost && url.Settings.RedirectScope.Allows(url.Host, target.Host) ? target.Host : null;
    }

    private NewUrl? ResolveTarget(ClaimedUrl url)
    {
        if (url.RedirectHops >= url.Settings.MaxRedirects)
        {
            return null;
        }

        if (!Uri.TryCreate(new Uri(url.Url), TargetUrl, out var target) || !IsWeb(target))
        {
            return null;
        }

        if (!UrlNormalizer.TryClean(target.AbsoluteUri, out var normalized) || normalized is null)
        {
            return null;
        }

        return new NewUrl(url.CrawlJobId, target.AbsoluteUri, normalized.AbsoluteUri, normalized.Authority, url.Depth, url.RedirectHops + 1, url.IsSeed);
    }

    private static bool IsWeb(Uri uri) => uri.Scheme is "http" or "https";
}
