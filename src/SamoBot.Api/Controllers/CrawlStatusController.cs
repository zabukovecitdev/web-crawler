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
    private const string PagesName = "Pages";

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

        var result = ResultOf(job, status, pageLink);
        return Ok(CrawlStatusDto.From(job, status, summaries.GetValueOrDefault(job.Id) ?? JobLinkSummary.Empty, result));
    }

    private CrawlResultDto? ResultOf(CrawlJob job, CrawlStatus status, JobLinkFacts? pageLink)
    {
        var done = job.Settings.Result == ResultKind.Page && status.Word == CrawlStatusService.Completed;
        return done && pageLink is not null
            ? CrawlResultDto.From(pageLink, PageUrl(nameof(PagesController.GetMarkdown), pageLink.Id), PageUrl(nameof(PagesController.GetContent), pageLink.Id))
            : null;
    }

    private string PageUrl(string action, int id) => Url.Action(action, PagesName, new { id }) ?? string.Empty;
}
