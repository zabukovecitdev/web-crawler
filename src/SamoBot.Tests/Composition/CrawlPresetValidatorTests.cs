using FluentAssertions;
using Microsoft.Extensions.Options;
using SamoBot.Adapters.Crawling;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Composition;

public class CrawlPresetValidatorTests
{
    private static ValidateOptionsResult Validate(string name, CrawlPreset preset, CrawlLimits? limits = null)
    {
        var options = new CrawlPresetOptions { Modes = new Dictionary<string, CrawlPreset> { [name] = preset } };
        return new CrawlPresetValidator(Options.Create(limits ?? new CrawlLimits())).Validate(null, options);
    }

    private static CrawlPreset With(CrawlSettings settings) => new() { Defaults = settings };

    [Fact]
    public void TheBuiltInPresetsAreValid() =>
        new CrawlPresetValidator(Options.Create(new CrawlLimits())).Validate(null, new CrawlPresetOptions()).Succeeded.Should().BeTrue();

    [Fact]
    public void TheBuiltInPresetsStayValidWhenTheServerCeilingIsLowerThanTheirUrlLimit() =>
        new CrawlPresetValidator(Options.Create(new CrawlLimits { MaxUrlsPerJob = 100 })).Validate(null, new CrawlPresetOptions()).Succeeded.Should().BeTrue();

    [Fact]
    public void AValidPresetWithEveryOverridableNameIsAccepted()
    {
        var preset = new CrawlPreset { Defaults = new CrawlSettings { MaxDepth = 10, MaxUrls = 50_000 }, Overridable = OverridableSettings.Set([.. OverridableSettings.All]) };

        Validate("docs-2", preset).Succeeded.Should().BeTrue();
    }

    [Fact]
    public void ANameOf64CharactersIsAccepted() =>
        Validate(new string('a', CrawlPresetValidator.MaxNameLength), new CrawlPreset()).Succeeded.Should().BeTrue();

    [Theory]
    [InlineData("")]
    [InlineData("Docs")]
    [InlineData("my mode")]
    [InlineData("-docs")]
    [InlineData("docs-")]
    [InlineData("do--cs")]
    [InlineData("docs_2")]
    [InlineData("custom")]
    [InlineData("CUSTOM")]
    public void AnInvalidOrReservedNameIsRejected(string name)
    {
        var result = Validate(name, new CrawlPreset());

        result.Failed.Should().BeTrue();
        result.FailureMessage.Should().Contain($"Crawler:Modes:{name}:");
    }

    [Fact]
    public void AnOverlongNameIsRejected() =>
        Validate(new string('a', CrawlPresetValidator.MaxNameLength + 1), new CrawlPreset()).Failed.Should().BeTrue();

    [Theory]
    [InlineData(-1, null, 5, "MaxDepth must be between")]
    [InlineData(11, null, 5, "MaxDepth must be between")]
    [InlineData(null, 0, 5, "MaxUrls must be at least 1")]
    [InlineData(null, null, -1, "MaxRedirects must be between")]
    [InlineData(null, null, 21, "MaxRedirects must be between")]
    public void ASettingOutsideItsRangeIsRejectedAndNamed(int? maxDepth, int? maxUrls, int maxRedirects, string message)
    {
        var result = Validate("docs", With(new CrawlSettings { MaxDepth = maxDepth, MaxUrls = maxUrls, MaxRedirects = maxRedirects }));

        result.Failed.Should().BeTrue();
        result.FailureMessage.Should().Contain(message);
    }

    [Fact]
    public void TheRangesComeFromTheLimits()
    {
        var limits = new CrawlLimits { MaxDepth = 2 };

        Validate("docs", With(new CrawlSettings { MaxDepth = 3 }), limits).Failed.Should().BeTrue();
        Validate("docs", With(new CrawlSettings { MaxDepth = 2 }), limits).Succeeded.Should().BeTrue();
    }

    [Fact]
    public void AUrlLimitAboveTheCeilingIsAcceptedBecauseTheCeilingCapsIt()
    {
        var limits = new CrawlLimits { MaxUrlsPerJob = 100 };

        Validate("docs", With(new CrawlSettings { MaxUrls = 500 }), limits).Succeeded.Should().BeTrue();
    }

    [Fact]
    public void AnUndefinedEnumValueIsRejected()
    {
        var result = Validate("docs", With(new CrawlSettings { RedirectScope = (RedirectScope)9, Result = (ResultKind)7 }));

        result.Failures!.Should().HaveCount(2);
        result.FailureMessage.Should().Contain("RedirectScope must be one of").And.Contain("Result must be one of");
    }

    [Fact]
    public void AnUnknownOverridableNameIsRejected()
    {
        var result = Validate("docs", new CrawlPreset { Overridable = OverridableSettings.Set("maxUrls") });

        result.FailureMessage.Should().Contain("Overridable names 'maxUrls'");
    }

    [Fact]
    public void EveryProblemIsReportedInOneAnswer()
    {
        var result = Validate("Docs", With(new CrawlSettings { MaxDepth = 99, MaxUrls = 0 }));

        result.Failures!.Should().HaveCount(3);
    }
}
