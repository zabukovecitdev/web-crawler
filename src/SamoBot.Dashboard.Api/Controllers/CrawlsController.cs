using System.Net;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using SamoBot.Core.Contracts;

namespace SamoBot.Dashboard.Api.Controllers;

[ApiController]
[Authorize]
[Route("api/v1/crawls")]
[Produces("application/json")]
public sealed class CrawlsController(CoreApiClient core) : ControllerBase
{
    [HttpGet]
    [ProducesResponseType<CrawlListDto>(StatusCodes.Status200OK)]
    public async Task<IActionResult> List([FromQuery] string? cursor, [FromQuery] int? limit, CancellationToken ct) =>
        Relay(await core.List(cursor, limit, ct));

    [HttpPost]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status202Accepted)]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    public async Task<IActionResult> Start([FromBody] StartCrawlBody body, CancellationToken ct) =>
        Relay(await core.Start(body, ct));

    [HttpGet("{id:guid}")]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    public async Task<IActionResult> Get(Guid id, CancellationToken ct) => Relay(await core.Get(id, ct));

    [HttpGet("{id:guid}/content")]
    [ProducesResponseType<ContentDto>(StatusCodes.Status200OK)]
    public async Task<IActionResult> Content(Guid id, [FromQuery] string? cursor, [FromQuery] int? limit, CancellationToken ct) =>
        Relay(await core.Content(id, cursor, limit, ct));

    [HttpDelete("{id:guid}")]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    public async Task<IActionResult> Cancel(Guid id, CancellationToken ct) => Relay(await core.Cancel(id, ct));

    private IActionResult Relay<T>(CoreApiResponse<T> response)
    {
        if (response.IsSuccess)
        {
            return StatusCode((int)response.Status, response.Value);
        }

        if (response.Status is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden or HttpStatusCode.BadGateway)
        {
            return Problem(
                "The dashboard could not reach the crawl service. Check CoreApi:BaseUrl and CoreApi:Key.",
                statusCode: StatusCodes.Status502BadGateway,
                title: "Crawl service unavailable");
        }

        return response.Problem is null
            ? StatusCode((int)response.Status)
            : new ContentResult { Content = response.Problem, ContentType = "application/problem+json", StatusCode = (int)response.Status };
    }
}
