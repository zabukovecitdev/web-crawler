using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Domain;

public class CrawlModeRulesTests
{
    [Fact]
    public void PageFollowsNoLinkAndAllowsTheSeedAndFiveRedirects()
    {
        var scope = CrawlModeRules.For(CrawlMode.Page, 7, 900);

        scope.Should().Be(new CrawlScope(CrawlMode.Page, new CrawlSettings(0, 6, false, false, RedirectScope.AnyHost)));
    }

    [Fact]
    public void SiteHasNoDepthLimitAndTheGivenUrlCapOnTheSameHost()
    {
        var scope = CrawlModeRules.For(CrawlMode.Site, 7, 50_000);

        scope.Should().Be(new CrawlScope(CrawlMode.Site, new CrawlSettings(null, 50_000, false, true, RedirectScope.WwwVariant)));
    }

    [Fact]
    public void SpiderTakesItsDepthAndLinkLimitAndFollowsExternalLinks()
    {
        var scope = CrawlModeRules.For(CrawlMode.Spider, 3, 500);

        scope.Should().Be(new CrawlScope(CrawlMode.Spider, new CrawlSettings(3, 500, true, false, RedirectScope.SameHost)));
    }

    [Fact]
    public void WithoutAModeTheJobBehavesAsTheJobsBeforeCrawlModes()
    {
        var scope = CrawlModeRules.For(null, 2, 10);

        scope.Should().Be(new CrawlScope(CrawlMode.Spider, new CrawlSettings(2, 10, false, false, RedirectScope.SameHost)));
    }
}
