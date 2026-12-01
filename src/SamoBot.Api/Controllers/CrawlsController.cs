using System.Security.Claims;
using FluentResults;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using Microsoft.Net.Http.Headers;
using SamoBot.Adapters.Http;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Ports;

namespace SamoBot.Api.Controllers;

[ApiController]
[Route("api/v1/crawls")]
[Authorize]
public sealed class CrawlsController(
    CrawlJobService service,
    ICrawlJobRepository jobs,
    IJobLinkReader links,
    IOptions<CrawlerNetworkOptions> options) : ControllerBase
{
    private const string RetryAfterSeconds = "2";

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
        return Accepted(statusUrl, new CrawlStartedDto(job.Token, job.Id, CrawlRequestMapper.ModeName(job.Mode), CrawlStatusService.Queued, statusUrl));
    }

    [HttpGet("{token:guid}")]
    public async Task<IActionResult> Get(Guid token, CancellationToken ct = default)
    {
        var job = await jobs.FindByToken(token, ct);
        if (job is null)
        {
            return NotFound();
        }

        var summaries = await links.Summarize([job.Id], ct);
        var pageLink = await FinalPageLink(job, ct);
        var status = CrawlStatusService.Describe(job, pageLink, sitemap: null);
        if (!status.Done)
        {
            Response.Headers[HeaderNames.RetryAfter] = RetryAfterSeconds;
        }

        return Ok(CrawlStatusDto.From(job, status, summaries.GetValueOrDefault(job.Id) ?? JobLinkSummary.Empty, pageLink));
    }

    private async Task<JobLinkFacts?> FinalPageLink(CrawlJob job, CancellationToken ct)
    {
        if (job.Mode != CrawlMode.Page || job.Status is not (CrawlJobStatus.Completed or CrawlJobStatus.Failed))
        {
            return null;
        }

        var query = new JobLinkQuery(JobLinkFilter.All, null, CrawlModeRules.PageMaxUrls, 0);
        return (await links.List(job.Id, query, ct)).Items.LastOrDefault();
    }

    private BadRequestObjectResult Invalid(IEnumerable<IError> errors)
    {
        var byField = errors
            .GroupBy(error => error.Metadata.TryGetValue(CrawlRequestMapper.FieldKey, out var field) ? (string)field : "url", error => error.Message)
            .ToDictionary(group => group.Key, group => group.ToArray());
        return BadRequest(new ValidationProblemDetails(byField));
    }
}
