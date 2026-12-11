using System.Security.Cryptography;
using System.Text;
using SamoBot.Core.Directives;
using SamoBot.Core.Directives.Rules;
using SamoBot.Core.Domain;
using SamoBot.Core.Parsing;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Crawling;

public sealed class PageProcessor(
    IPageParser parser,
    IMarkdownConverter markdown,
    PageContextFactory contexts,
    PagePolicyEvaluator policies,
    LinkSelector links,
    TimeProvider timeProvider)
{
    public const string NotText = "not-text";
    public const string Empty = "empty";
    public const string NoArchive = "noarchive";
    public const string CanonicalElsewhere = "canonical-elsewhere";
    public const string NoIndex = "noindex";

    public CrawledPage Process(ClaimedUrl url, FetchResponse response)
    {
        if (!response.IsStoredType)
        {
            return CrawledPage.Without(response.StatusCode, NotText);
        }

        if (!response.HasContent)
        {
            return CrawledPage.Without(response.StatusCode, Empty);
        }

        var context = contexts.Create(ToFetch(url, response), Parse(response));
        var policy = policies.Evaluate(context);
        var queued = links.UrlsToQueue(context, policy);
        var skip = SkipReason(context, policy);
        var content = skip is null ? Content(url, response, context) : null;
        return new CrawledPage(response.StatusCode, content, skip, queued);
    }

    private string? SkipReason(PageContext context, PagePolicy policy)
    {
        if (!policy.Archive)
        {
            return NoArchive;
        }

        if (NonCanonicalPageRule.IsCopy(context))
        {
            return CanonicalElsewhere;
        }

        return policy.AllowsIndexingAt(timeProvider.GetUtcNow()) ? null : NoIndex;
    }

    private ParsedPage Parse(FetchResponse response)
    {
        using var stream = new MemoryStream(response.Content!, writable: false);
        return parser.Parse(stream, response.StoredContentType);
    }

    private PageContent Content(ClaimedUrl url, FetchResponse response, PageContext context)
    {
        var text = Encoding.UTF8.GetString(response.Content!);
        var body = response.IsHtml ? markdown.Convert(text, context.PageUrl) : text.Trim();
        return new PageContent
        {
            Url = url.Url,
            NormalizedUrl = url.NormalizedUrl,
            CanonicalUrl = context.Canonical is { } canonical ? LinkResolver.Normalize(canonical) : null,
            Title = context.Page.Title,
            Description = context.Page.Description,
            Language = context.Page.Language,
            StatusCode = response.StatusCode,
            Markdown = body,
            ContentHash = Hash(body),
            Truncated = response.BodyTruncated
        };
    }

    private static string Hash(string text) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static FetchToParse ToFetch(ClaimedUrl url, FetchResponse response) => new()
    {
        UrlId = url.Id,
        CrawlJobId = url.CrawlJobId,
        Url = url.Url,
        Depth = url.Depth,
        ContentType = response.StoredContentType,
        AllowedHosts = url.AllowedHosts,
        Settings = url.Settings,
        ResponseHeaders = response.ResponseHeaders
    };
}
