using System.Net;
using FluentAssertions;
using Microsoft.AspNetCore.Mvc;
using SamoBot.Api.Contracts;
using SamoBot.Api.Controllers;
using SamoBot.Core.Domain;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class CrawlModesControllerTests
{
    private static CrawlModesDto Get(CrawlPresetOptions presets, CrawlLimits limits) =>
        new CrawlModesController(presets, limits).Get().Result.Should().BeOfType<OkObjectResult>().Which.Value.Should().BeOfType<CrawlModesDto>().Subject;

    [Fact]
    public void GetListsTheLimitsOfTheServer()
    {
        var body = Get(TestPresets.Fresh(), new CrawlLimits { MaxUrlsPerJob = 1000, MaxLinkLimit = 200, MaxDepth = 4 });

        body.Limits.Should().Be(new CrawlLimitsDto(1000, 200, 4));
    }

    [Fact]
    public void GetListsTheBuiltInModesWithTheirTextSettingsAndLocks()
    {
        var body = Get(TestPresets.Fresh(), new CrawlLimits());

        body.Modes.Select(mode => mode.Name).Should().Equal("page", "site", "spider");
        var page = body.Modes[0];
        (page.Title, page.Line, page.Settings).Should().Be(
            ("Single page", "Fetch one page and get it as Markdown.", new CrawlSettingsDto(0, null, 5, false, false, "anyhost", "page")));
        page.Overridable.Should().BeEmpty();
        body.Modes[1].Overridable.Should().Equal("maxDepth", "linkLimit");
        body.Modes[2].Settings.Should().Be(new CrawlSettingsDto(3, 500, 5, true, false, "samehost", "progress"));
        body.Modes[2].Overridable.Should().Equal("maxDepth", "linkLimit", "followExternalLinks");
    }

    [Fact]
    public void GetListsAModeOfTheConfigurationAndFallsBackToItsNameWithoutATitle()
    {
        var presets = TestPresets.Fresh();
        presets.Modes["docs"] = new CrawlPreset { Defaults = new CrawlSettings { MaxDepth = 2 } };

        var docs = Get(presets, new CrawlLimits()).Modes.Single(mode => mode.Name == "docs");

        (docs.Title, docs.Settings.MaxDepth).Should().Be(("docs", 2));
        docs.Overridable.Should().BeEmpty();
    }

    [Fact]
    public async Task GetRequiresAuthentication()
    {
        await using var host = await AuthTestHost.StartAsync([], []);

        var response = await host.Client.SendAsync(AuthTestHost.Request(HttpMethod.Get, "/api/v1/crawl-modes"));

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }
}
