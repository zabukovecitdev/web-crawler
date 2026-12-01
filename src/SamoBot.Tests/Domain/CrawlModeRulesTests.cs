using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Domain;

public class CrawlModeRulesTests
{
    [Fact]
    public void PageFollowsNoLinkAndAllowsTheSeedAndFiveRedirects()
    {
        var scope = CrawlModeRules.For(CrawlMode.Page, 7, 900);

        scope.Should().Be(new CrawlScope(CrawlMode.Page, 0, 6, false));
    }

    [Fact]
    public void SiteHasNoDepthLimitAndTheGivenUrlCapOnTheSameHost()
    {
        var scope = CrawlModeRules.For(CrawlMode.Site, 7, 50_000);

        scope.Should().Be(new CrawlScope(CrawlMode.Site, null, 50_000, false));
    }

    [Fact]
    public void SpiderTakesItsDepthAndLinkLimitAndFollowsExternalLinks()
    {
        var scope = CrawlModeRules.For(CrawlMode.Spider, 3, 500);

        scope.Should().Be(new CrawlScope(CrawlMode.Spider, 3, 500, true));
    }

    [Fact]
    public void WithoutAModeTheJobBehavesAsTheJobsBeforeCrawlModes()
    {
        var scope = CrawlModeRules.For(null, 2, 10);

        scope.Should().Be(new CrawlScope(CrawlMode.Spider, 2, 10, false));
    }
}
