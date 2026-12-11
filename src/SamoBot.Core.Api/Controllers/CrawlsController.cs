using System.Globalization;
using System.Security.Claims;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.ModelBinding;
using SamoBot.Core.Api.Authentication;
using SamoBot.Core.Api.Contracts;
using SamoBot.Core.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Api.Controllers;

[ApiController]
[Authorize]
[Route("v1/crawls")]
[Produces("application/json")]
public sealed class CrawlsController(CrawlService crawls) : ControllerBase
{
    public const string ReplayedHeader = "Idempotent-Replayed";
    private const int RetryAfterSeconds = 2;

    [HttpPost]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status202Accepted)]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    [ProducesResponseType<ValidationProblemDetails>(StatusCodes.Status400BadRequest)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status429TooManyRequests)]
    public async Task<IActionResult> Start([FromBody] StartCrawlBody body, CancellationToken ct)
    {
        var result = await crawls.Start(body.ToRequest(), Owner(User), ct);
        return result.Kind switch
        {
            StartKind.Created => Accepted(Location(result), CrawlMapper.ToDto(result.Crawl!)),
            StartKind.Replayed => Replayed(result),
            StartKind.Conflict => Conflict(result),
            StartKind.TooManyActive => Problem(
                "Wait for one of your crawls to finish, or cancel one, before starting another.",
                statusCode: StatusCodes.Status429TooManyRequests,
                title: "Too many active crawls"),
            _ => ValidationProblem(Errors(result))
        };
    }

    [HttpGet]
    [ProducesResponseType<CrawlListDto>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status400BadRequest)]
    public async Task<IActionResult> List([FromQuery] string? cursor, [FromQuery] int? limit, CancellationToken ct)
    {
        var list = await crawls.List(Owner(User), cursor, limit, ct);
        return list.CursorInvalid ? InvalidCursor() : Ok(CrawlMapper.ToDto(list));
    }

    [HttpGet("{id:guid}")]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> Get(Guid id, CancellationToken ct)
    {
        var view = await crawls.Status(id, TimeSpan.Zero, ct);
        if (view is null)
        {
            return NotFound();
        }

        if (!view.Job.Status.IsDone())
        {
            Response.Headers.RetryAfter = RetryAfterSeconds.ToString(CultureInfo.InvariantCulture);
        }

        return Ok(CrawlMapper.ToDto(view));
    }

    [HttpGet("{id:guid}/content")]
    [ProducesResponseType<ContentDto>(StatusCodes.Status200OK)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> Content(
        Guid id, [FromQuery] string? cursor, [FromQuery] int? limit, [FromQuery] string? url, [FromQuery] int? maxChars, CancellationToken ct)
    {
        var page = await crawls.Content(new ContentRequest(id, cursor, limit, url, maxChars), ct);
        if (page is null)
        {
            return NotFound();
        }

        return page.CursorInvalid ? InvalidCursor() : Ok(CrawlMapper.ToDto(page));
    }

    [HttpDelete("{id:guid}")]
    [ProducesResponseType<CrawlDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> Cancel(Guid id, CancellationToken ct)
    {
        var view = await crawls.Cancel(id, ct);
        return view is null ? NotFound() : Ok(CrawlMapper.ToDto(view));
    }

    public static string Owner(ClaimsPrincipal user) =>
        user.FindFirstValue(ClaimTypes.NameIdentifier) ?? ApiKeyAuthenticationHandler.Owner;

    private ObjectResult InvalidCursor() =>
        Problem("The cursor is not one this API returned.", statusCode: StatusCodes.Status400BadRequest, title: "Invalid cursor");

    private OkObjectResult Replayed(StartResult result)
    {
        Response.Headers[ReplayedHeader] = "true";
        Response.Headers.Location = Location(result);
        return Ok(CrawlMapper.ToDto(result.Crawl!));
    }

    private ObjectResult Conflict(StartResult result)
    {
        var problem = ProblemDetailsFactory.CreateProblemDetails(
            HttpContext,
            StatusCodes.Status422UnprocessableEntity,
            "Idempotency key reused with different options",
            detail: "This conversation already crawled this URL with other options. Use the existing crawl, or send a new conversation id.");
        problem.Extensions["crawl"] = CrawlMapper.ToDto(result.Crawl!);
        return new ObjectResult(problem) { StatusCode = StatusCodes.Status422UnprocessableEntity };
    }

    private static string Location(StartResult result) => $"{CrawlMapper.BasePath}/{result.Crawl!.Job.Token}";

    private static ModelStateDictionary Errors(StartResult result)
    {
        var state = new ModelStateDictionary();
        foreach (var (field, message) in result.Errors!)
        {
            state.AddModelError(field, message);
        }

        return state;
    }
}
