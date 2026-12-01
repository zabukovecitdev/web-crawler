using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Net.Http.Headers;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Ports;

namespace SamoBot.Api.Controllers;

[ApiController]
[Route("api/v1/crawls")]
[Authorize]
public sealed class CrawlStatusController(ICrawlJobRepository jobs, IJobLinkReader links) : ControllerBase
{
    private const string RetryAfterSeconds = "2";

    [HttpGet("{token:guid}")]
    public async Task<IActionResult> Get(Guid token, CancellationToken ct = default)
    {
        var job = await jobs.FindByToken(token, ct);
        if (job is null)
        {
            return NotFound();
        }

        var summaries = await links.Summarize([job.Id], ct);
        var pageLink = await links.FinalLink(job, ct);
        var status = CrawlStatusService.Describe(job, pageLink, CrawlStatusService.SeedingOf(job));
        if (!status.Done)
        {
            Response.Headers[HeaderNames.RetryAfter] = RetryAfterSeconds;
        }

        return Ok(CrawlStatusDto.From(job, status, summaries.GetValueOrDefault(job.Id) ?? JobLinkSummary.Empty, pageLink));
    }
}
