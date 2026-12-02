using FluentAssertions;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Api;

public class CrawlRequestMapperTests
{
    private static readonly CrawlPresets Presets = new();

    private static CreateCrawlRequest Request(string mode, int? linkLimit = null, int? maxDepth = null, bool? followExternalLinks = null) =>
        new() { Mode = mode, Url = "https://a.example/", LinkLimit = linkLimit, MaxDepth = maxDepth, FollowExternalLinks = followExternalLinks };

    private static NewCrawlJob Job(CreateCrawlRequest request, CrawlPresets? presets = null) =>
        CrawlRequestMapper.ToNewJob(request, "u1", presets ?? Presets).Value;

    private static string Field(FluentResults.IError error) => (string)error.Metadata[CrawlRequestMapper.FieldKey];

    [Fact]
    public void APageRequestTakesTheSettingsOfThePagePreset()
    {
        var job = Job(Request("page"));

        (job.OwnerUserId, job.Mode).Should().Be(("u1", "page"));
        job.Settings.Should().Be(new CrawlSettings(0, 6, false, false, RedirectScope.AnyHost));
        job.SeedUrls.Should().Equal("https://a.example/");
    }

    [Fact]
    public void ASiteRequestTakesTheSettingsOfTheSitePresetWhateverTheCaseOfTheMode()
    {
        var job = Job(Request("SITE"));

        (job.Mode, job.Settings).Should().Be(("site", new CrawlSettings(null, null, false, true, RedirectScope.WwwVariant)));
    }

    [Fact]
    public void ASpiderRequestTakesTheSettingsOfTheSpiderPreset()
    {
        var job = Job(Request("spider"));

        (job.Mode, job.Settings).Should().Be(("spider", new CrawlSettings(3, 500, true, false, RedirectScope.SameHost)));
    }

    [Theory]
    [InlineData("page")]
    [InlineData("site")]
    [InlineData("spider")]
    public void ARequestMayOverrideTheLinkLimitTheDepthAndExternalLinksOfAnyMode(string mode)
    {
        var job = Job(Request(mode, 10_000, 10, true));

        (job.Settings.MaxUrls, job.Settings.MaxDepth, job.Settings.FollowExternalLinks).Should().Be((10_000, 10, true));
    }

    [Fact]
    public void ADepthOfZeroIsAllowedForAnyMode()
    {
        var job = Job(Request("spider", maxDepth: 0));

        job.Settings.MaxDepth.Should().Be(0);
    }

    [Fact]
    public void AnOverrideDoesNotChangeTheOtherSettingsOfThePreset()
    {
        var job = Job(Request("site", maxDepth: 2));

        job.Settings.Should().Be(new CrawlSettings(2, null, false, true, RedirectScope.WwwVariant));
    }

    [Fact]
    public void AModeAddedToTheConfigurationNeedsNoCode()
    {
        var presets = new CrawlPresets();
        presets.Modes["docs"] = new CrawlPreset { MaxDepth = 2, MaxUrls = 100, SeedFromSitemap = true };

        var job = Job(Request("Docs", linkLimit: 50), presets);

        (job.Mode, job.Settings).Should().Be(("docs", new CrawlSettings(2, 50, false, true, RedirectScope.SameHost)));
    }

    [Theory]
    [InlineData("")]
    [InlineData("crawl")]
    [InlineData("1")]
    public void AnUnknownModeIsRejectedAndTheKnownModesAreListed(string mode)
    {
        var result = CrawlRequestMapper.ToNewJob(Request(mode), null, Presets);

        result.Errors.Select(Field).Should().Equal("mode");
        result.Errors[0].Message.Should().Be("The mode must be one of: page, site, spider.");
    }

    [Theory]
    [InlineData(0, 3, "linkLimit")]
    [InlineData(10_001, 3, "linkLimit")]
    [InlineData(500, -1, "maxDepth")]
    [InlineData(500, 11, "maxDepth")]
    public void ALimitOutsideItsRangeIsRejectedForAnyMode(int linkLimit, int maxDepth, string field)
    {
        var result = CrawlRequestMapper.ToNewJob(Request("site", linkLimit, maxDepth), null, Presets);

        result.Errors.Select(Field).Should().Equal(field);
    }
}
