using FluentAssertions;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Api;

public class CrawlRequestMapperTests
{
    private static readonly CrawlLimits Limits = new();

    private static CreateCrawlRequest Request(string mode, int? linkLimit = null, int? maxDepth = null, bool? followExternalLinks = null) =>
        new() { Mode = mode, Url = "https://a.example/", LinkLimit = linkLimit, MaxDepth = maxDepth, FollowExternalLinks = followExternalLinks };

    private static NewCrawlJob Job(CreateCrawlRequest request, CrawlPresetOptions? presets = null) =>
        CrawlRequestMapper.ToNewJob(request, "u1", presets ?? TestPresets.Fresh(), Limits).Value;

    private static FluentResults.Result<NewCrawlJob> Mapped(CreateCrawlRequest request) =>
        CrawlRequestMapper.ToNewJob(request, null, TestPresets.Fresh(), Limits);

    private static string Field(FluentResults.IError error) => (string)error.Metadata[CrawlRequestMapper.FieldKey];

    [Fact]
    public void APageRequestTakesTheSettingsOfThePagePreset()
    {
        var job = Job(Request("page"));

        (job.OwnerUserId, job.Mode).Should().Be(("u1", "page"));
        job.Settings.Should().Be(new CrawlSettings { MaxDepth = 0, RedirectScope = RedirectScope.AnyHost, Result = ResultKind.Page });
        job.SeedUrls.Should().Equal("https://a.example/");
    }

    [Fact]
    public void ASiteRequestTakesTheSettingsOfTheSitePresetWhateverTheCaseOfTheMode()
    {
        var job = Job(Request("SITE"));

        (job.Mode, job.Settings).Should().Be(("site", new CrawlSettings { SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant }));
    }

    [Fact]
    public void ASpiderRequestTakesTheSettingsOfTheSpiderPreset()
    {
        var job = Job(Request("spider"));

        (job.Mode, job.Settings).Should().Be(("spider", new CrawlSettings { MaxDepth = 3, MaxUrls = 500, FollowExternalLinks = true }));
    }

    [Fact]
    public void ASpiderRequestMayOverrideTheLinkLimitTheDepthAndExternalLinks()
    {
        var job = Job(Request("spider", 10_000, 10, false));

        (job.Settings.MaxUrls, job.Settings.MaxDepth, job.Settings.FollowExternalLinks).Should().Be((10_000, 10, false));
    }

    [Fact]
    public void ASiteRequestMayOverrideTheLinkLimitAndTheDepthOnly()
    {
        var job = Job(Request("site", 20, 0));

        (job.Settings.MaxUrls, job.Settings.MaxDepth).Should().Be((20, 0));
    }

    [Fact]
    public void AnOverrideDoesNotChangeTheOtherSettingsOfThePreset()
    {
        var job = Job(Request("site", maxDepth: 2));

        job.Settings.Should().Be(new CrawlSettings { MaxDepth = 2, SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant });
    }

    [Theory]
    [InlineData("page", 5, null, null, "linkLimit")]
    [InlineData("page", null, 2, null, "maxDepth")]
    [InlineData("page", null, null, true, "followExternalLinks")]
    [InlineData("site", null, null, true, "followExternalLinks")]
    public void AnOverrideOfALockedSettingIsRejectedAndNamesTheField(string mode, int? linkLimit, int? maxDepth, bool? external, string field)
    {
        var result = Mapped(Request(mode, linkLimit, maxDepth, external));

        result.Errors.Select(Field).Should().Equal(field);
        result.Errors[0].Message.Should().Be($"The {field} cannot be changed in the {mode} mode.");
    }

    [Fact]
    public void EveryProblemOfTheRequestIsCollectedTogether()
    {
        var request = new CreateCrawlRequest { Mode = "page", Url = "ftp://a.example/", LinkLimit = 0, MaxDepth = 99, FollowExternalLinks = true };

        var result = Mapped(request);

        result.Errors.Select(Field).Should().BeEquivalentTo("url", "linkLimit", "maxDepth", "followExternalLinks");
    }

    [Fact]
    public void AModeAddedToTheConfigurationNeedsNoCode()
    {
        var presets = TestPresets.Fresh();
        presets.Modes["docs"] = new CrawlPreset
        {
            Defaults = new CrawlSettings { MaxDepth = 2, MaxUrls = 100, SeedFromSitemap = true },
            Overridable = OverridableSettings.Set(OverridableSettings.LinkLimit)
        };

        var job = Job(Request("Docs", linkLimit: 50), presets);

        (job.Mode, job.Settings).Should().Be(("docs", new CrawlSettings { MaxDepth = 2, MaxUrls = 50, SeedFromSitemap = true }));
    }

    [Theory]
    [InlineData("")]
    [InlineData("crawl")]
    [InlineData("1")]
    public void AnUnknownModeIsRejectedAndTheKnownModesAreListed(string mode)
    {
        var result = Mapped(Request(mode));

        result.Errors.Select(Field).Should().Equal("mode");
        result.Errors[0].Message.Should().Be("The mode must be one of: page, site, spider.");
    }

    [Theory]
    [InlineData(0, 3, "linkLimit")]
    [InlineData(10_001, 3, "linkLimit")]
    [InlineData(500, -1, "maxDepth")]
    [InlineData(500, 11, "maxDepth")]
    public void ALimitOutsideItsRangeIsRejected(int linkLimit, int maxDepth, string field)
    {
        var result = Mapped(Request("spider", linkLimit, maxDepth));

        result.Errors.Select(Field).Should().Equal(field);
    }

    [Fact]
    public void TheRangesComeFromTheLimits()
    {
        var limits = new CrawlLimits { MaxLinkLimit = 50, MaxDepth = 2 };

        var result = CrawlRequestMapper.ToNewJob(Request("spider", 51, 3), null, TestPresets.Fresh(), limits);

        result.Errors.Select(Field).Should().Equal("linkLimit", "maxDepth");
    }
}
