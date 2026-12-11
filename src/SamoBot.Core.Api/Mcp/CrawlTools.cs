using System.ComponentModel;
using ModelContextProtocol;
using ModelContextProtocol.Server;
using SamoBot.Core.Api.Contracts;
using SamoBot.Core.Api.Controllers;
using SamoBot.Core.Contracts;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Api.Mcp;

[McpServerToolType]
public sealed class CrawlTools(CrawlService crawls, IHttpContextAccessor http)
{
    public const int DefaultMcpPages = 5;
    public const int DefaultMcpChars = 200_000;

    [McpServerTool(Name = "start_crawl")]
    [Description("Starts crawling a URL and returns the crawl id. Calling it again with the same conversationId and url returns the same crawl. Use scope page for one page, or site to follow links on the same site. robots.txt and rate limits are always respected.")]
    public async Task<CrawlDto> StartCrawl(
        [Description("An id for this conversation that you keep for its whole length, such as a UUID.")] string conversationId,
        [Description("The absolute http or https URL to crawl.")] string url,
        [Description("page (default) fetches one page; site also follows links on the same site.")] string? scope = null,
        [Description("For scope site: the most pages to fetch (default 100).")] int? maxPages = null,
        [Description("For scope site: how many links deep to follow from the URL (default 5).")] int? maxDepth = null,
        CancellationToken cancellationToken = default)
    {
        var owner = CrawlsController.Owner(http.HttpContext!.User);
        var result = await crawls.Start(new Core.Domain.CrawlRequest(conversationId, url, scope, maxPages, maxDepth), owner, cancellationToken);
        return result.Kind switch
        {
            StartKind.Created or StartKind.Replayed => CrawlMapper.ToDto(result.Crawl!),
            StartKind.Conflict => throw new McpException(
                $"This conversation already crawled this URL with other options. The existing crawl is {result.Crawl!.Job.Token}."),
            StartKind.TooManyActive => throw new McpException("Too many crawls are running. Wait for one to finish before starting another."),
            _ => throw new McpException(string.Join(" ", result.Errors!.Select(error => $"{error.Key}: {error.Value}")))
        };
    }

    [McpServerTool(Name = "get_crawl_status", ReadOnly = true)]
    [Description("Returns the status and progress of a crawl. Set waitSeconds to wait up to 25 seconds for the crawl to finish before answering.")]
    public async Task<CrawlDto> GetCrawlStatus(
        [Description("The crawl id that start_crawl returned.")] Guid id,
        [Description("Seconds to wait for the crawl to finish, from 0 to 25 (default 0).")] int waitSeconds = 0,
        CancellationToken cancellationToken = default)
    {
        var wait = TimeSpan.FromSeconds(Math.Clamp(waitSeconds, 0, (int)CrawlService.MaxWait.TotalSeconds));
        var view = await crawls.Status(id, wait, cancellationToken) ?? throw NotFound(id);
        return CrawlMapper.ToDto(view);
    }

    [McpServerTool(Name = "get_crawl_content", ReadOnly = true)]
    [Description("Returns the cleaned Markdown of crawled pages, a few at a time. Pass nextCursor back as cursor to read the next pages. Pass url to read one page.")]
    public async Task<ContentDto> GetCrawlContent(
        [Description("The crawl id that start_crawl returned.")] Guid id,
        [Description("The nextCursor from the previous call, to read on.")] string? cursor = null,
        [Description("How many pages to return, from 1 to 100 (default 5).")] int? limit = null,
        [Description("Return only the page with this URL.")] string? url = null,
        [Description("The most characters of Markdown to return per page (default 200000).")] int? maxChars = null,
        CancellationToken cancellationToken = default)
    {
        var request = new ContentRequest(id, cursor, limit ?? DefaultMcpPages, url, maxChars ?? DefaultMcpChars);
        var page = await crawls.Content(request, cancellationToken) ?? throw NotFound(id);
        return page.CursorInvalid ? throw new McpException("The cursor is not one this tool returned.") : CrawlMapper.ToDto(page);
    }

    private static McpException NotFound(Guid id) => new($"No crawl has the id {id}. It may have expired.");
}
