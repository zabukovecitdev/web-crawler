using System.Security.Claims;
using FluentResults;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using SamoBot.Adapters.Http;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Api.Controllers;

[ApiController]
[Route("api/v1/crawls")]
[Authorize]
public sealed class CrawlsController(
    CrawlJobService service,
    IOptions<CrawlerNetworkOptions> options) : ControllerBase
{
    [HttpPost]
    public async Task<IActionResult> Create([FromBody] CreateCrawlRequest request, CancellationToken ct = default)
    {
        var owner = User.FindFirst(ClaimTypes.NameIdentifier)?.Value;
        var input = CrawlRequestMapper.ToNewJob(request, owner, options.Value.SiteModeMaxUrls);
        var created = input.IsFailed ? input.ToResult<CrawlJob>() : await service.CreateAndStart(input.Value, ct);
        if (created.IsFailed)
        {
            return Invalid(created.Errors);
        }

        var job = created.Value;
        var statusUrl = $"/api/v1/crawls/{job.Token}";
        var status = CrawlStatusService.Describe(job, null, CrawlStatusService.SeedingOf(job)).Word;
        return Accepted(statusUrl, new CrawlStartedDto(job.Token, job.Id, CrawlRequestMapper.ModeName(job.Mode), status, statusUrl));
    }

    private BadRequestObjectResult Invalid(IEnumerable<IError> errors)
    {
        var byField = errors
            .GroupBy(error => error.Metadata.TryGetValue(CrawlRequestMapper.FieldKey, out var field) ? (string)field : "url", error => error.Message)
            .ToDictionary(group => group.Key, group => group.ToArray());
        return BadRequest(new ValidationProblemDetails(byField));
    }
}
