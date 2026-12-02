using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Domain;

public class CrawlPresetOptionsTests
{
    [Fact]
    public void ThePagePresetFetchesOnePageAndFollowsRedirectsToAnyHostAndShowsThePage() =>
        TestPresets.Settings("page").Should().Be(new CrawlSettings { MaxDepth = 0, RedirectScope = RedirectScope.AnyHost, Result = ResultKind.Page });

    [Fact]
    public void TheSitePresetSeedsFromTheSitemapWithoutALimitAndStaysOnTheHostAndItsWwwVariant() =>
        TestPresets.Settings("site").Should().Be(new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant });

    [Fact]
    public void TheSpiderPresetFollowsLinksToOtherSitesThreeLevelsDeepUpToFiveHundredLinks() =>
        TestPresets.Settings("spider").Should().Be(new CrawlSettings { MaxDepth = 3, MaxUrls = 500, FollowExternalLinks = true });

    [Theory]
    [InlineData("page", new string[0])]
    [InlineData("site", new[] { "maxDepth", "linkLimit" })]
    [InlineData("spider", new[] { "maxDepth", "linkLimit", "followExternalLinks" })]
    public void EachBuiltInPresetLocksEverythingExceptItsOverridableSettings(string mode, string[] overridable) =>
        TestPresets.Fresh().Find(mode)!.Overridable.Should().BeEquivalentTo(overridable);

    [Fact]
    public void TheBuiltInPresetsCarryTheTextTheDashboardShows()
    {
        var presets = TestPresets.Fresh();

        presets.Modes.Values.Select(preset => preset.Title).Should().Equal("Single page", "Whole site", "Spider");
        presets.Modes.Values.Should().OnlyContain(preset => preset.Line.Length > 0);
    }

    [Theory]
    [InlineData("page")]
    [InlineData("Site")]
    [InlineData(" SPIDER ")]
    public void FindIgnoresTheCaseAndTheSpacesOfTheName(string mode) =>
        TestPresets.Fresh().Find(mode).Should().NotBeNull();

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("custom")]
    [InlineData("docs")]
    public void FindReturnsNothingForAnUnknownName(string? mode) =>
        TestPresets.Fresh().Find(mode).Should().BeNull();

    [Fact]
    public void APresetHasTheStayOnTheHostDefaultsAndNothingOverridable()
    {
        var preset = new CrawlPreset();

        preset.Defaults.Should().Be(new CrawlSettings { RedirectScope = RedirectScope.SameHost, Result = ResultKind.Progress, MaxRedirects = 5 });
        preset.Overridable.Should().BeEmpty();
    }

    [Theory]
    [InlineData(null, 50_000, 50_000)]
    [InlineData(500, 50_000, 500)]
    [InlineData(90_000, 50_000, 50_000)]
    [InlineData(null, 1_000, 1_000)]
    public void CapAppliesTheCeilingToAJobWithAndWithoutALimit(int? maxUrls, int ceiling, int expected) =>
        new CrawlLimits { MaxUrlsPerJob = ceiling }.Cap(maxUrls).Should().Be(expected);

    [Fact]
    public void TheDefaultLimitsMatchTheDocumentedCeilings() =>
        (new CrawlLimits().MaxUrlsPerJob, new CrawlLimits().MaxLinkLimit, new CrawlLimits().MaxDepth).Should().Be((50_000, 10_000, 10));
}
