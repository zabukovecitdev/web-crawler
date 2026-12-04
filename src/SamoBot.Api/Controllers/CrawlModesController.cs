using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;

namespace SamoBot.Api.Controllers;

[ApiController]
[Route("api/v1/crawl-modes")]
[Authorize]
public sealed class CrawlModesController(CrawlPresetOptions presets, CrawlLimits limits) : ControllerBase
{
    [HttpGet]
    public ActionResult<CrawlModesDto> Get() => Ok(CrawlModesDto.From(presets, limits));
}
