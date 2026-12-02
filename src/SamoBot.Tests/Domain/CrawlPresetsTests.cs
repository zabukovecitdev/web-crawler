using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Domain;

public class CrawlPresetsTests
{
    private static CrawlSettings Built(string mode) => new CrawlPresets().Find(mode)!.ToSettings();

    [Fact]
    public void ThePagePresetFetchesOnePageAndFollowsUpToFiveRedirectsToAnyHost() =>
        Built("page").Should().Be(new CrawlSettings(0, 6, false, false, RedirectScope.AnyHost));

    [Fact]
    public void TheSitePresetSeedsFromTheSitemapWithoutALimitAndStaysOnTheHostAndItsWwwVariant() =>
        Built("site").Should().Be(new CrawlSettings(null, null, false, true, RedirectScope.WwwVariant));

    [Fact]
    public void TheSpiderPresetFollowsLinksToOtherSitesThreeLevelsDeepUpToFiveHundredLinks() =>
        Built("spider").Should().Be(new CrawlSettings(3, 500, true, false, RedirectScope.SameHost));

    [Theory]
    [InlineData("page")]
    [InlineData("Site")]
    [InlineData(" SPIDER ")]
    public void FindIgnoresTheCaseAndTheSpacesOfTheName(string mode) =>
        new CrawlPresets().Find(mode).Should().NotBeNull();

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("custom")]
    [InlineData("docs")]
    public void FindReturnsNothingForAnUnknownName(string? mode) =>
        new CrawlPresets().Find(mode).Should().BeNull();

    [Fact]
    public void APresetHasTheStayOnTheHostDefaults() =>
        new CrawlPreset().ToSettings().Should().Be(new CrawlSettings(null, null, false, false, RedirectScope.SameHost));
}
