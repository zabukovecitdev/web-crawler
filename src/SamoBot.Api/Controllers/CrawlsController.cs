using System.Security.Claims;
using FluentResults;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Api.Controllers;

[ApiController]
[Route("api/v1/crawls")]
[Authorize]
public sealed class CrawlsController(
    CrawlJobService service,
    CrawlPresetOptions presets,
    CrawlLimits limits) : ControllerBase
{
    private const string StatusController = "CrawlStatus";

    [HttpPost]
    public async Task<IActionResult> Create([FromBody] CreateCrawlRequest request, CancellationToken ct = default)
    {
        var owner = User.FindFirst(ClaimTypes.NameIdentifier)?.Value;
        var input = CrawlRequestMapper.ToNewJob(request, owner, presets, limits);
        if (input.IsFailed)
        {
            return Invalid(input.Errors);
        }

        var created = await service.CreateAndStart(input.Value, ct);
        return created.IsFailed ? JobActionResults.Failed(created.Errors) : Started(created.Value);
    }

    private AcceptedAtActionResult Started(CrawlJob job)
    {
        var route = new { token = job.Token };
        var statusUrl = Url.Action(nameof(CrawlStatusController.Get), StatusController, route) ?? string.Empty;
        var word = CrawlStatusService.Describe(job, null, CrawlStatusService.SeedingOf(job)).Word;
        return AcceptedAtAction(nameof(CrawlStatusController.Get), StatusController, route, new CrawlStartedDto(job.Token, job.Id, job.Mode, word, statusUrl));
    }

    private BadRequestObjectResult Invalid(IEnumerable<IError> errors)
    {
        var byField = errors
            .GroupBy(error => (string)error.Metadata[CrawlRequestMapper.FieldKey], error => error.Message)
            .ToDictionary(group => group.Key, group => group.ToArray());
        return BadRequest(new ValidationProblemDetails(byField));
    }
}
