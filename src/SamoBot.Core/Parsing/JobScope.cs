using SamoBot.Core.Domain;

namespace SamoBot.Core.Parsing;

public static class JobScope
{
    public static IReadOnlyList<NewUrl> Filter(FetchToParse parent, IReadOnlyList<string> urls) =>
        FilterAtDepth(parent, urls, parent.Depth + 1);

    public static IReadOnlyList<NewUrl> FilterAtDepth(FetchToParse parent, IReadOnlyList<string> urls, int depth)
    {
        if (parent.Settings.MaxDepth is { } maxDepth && depth > maxDepth)
        {
            return [];
        }

        return urls
            .Select(url => new Uri(url))
            .Where(uri => IsAllowedHost(parent, uri.Authority))
            .Select(uri => new NewUrl(parent.CrawlJobId, uri.AbsoluteUri, uri.AbsoluteUri, uri.Authority, depth))
            .ToList();
    }

    private static bool IsAllowedHost(FetchToParse parent, string host) =>
        parent.Settings.FollowExternalLinks || parent.AllowedHosts.Contains(host, StringComparer.OrdinalIgnoreCase);
}
