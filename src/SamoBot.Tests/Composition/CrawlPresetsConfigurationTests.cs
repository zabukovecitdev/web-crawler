using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using SamoBot.Adapters;
using SamoBot.Core;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Composition;

public class CrawlPresetsConfigurationTests
{
    private static ServiceProvider Provider(params (string Key, string Value)[] values)
    {
        var settings = values.ToDictionary(pair => pair.Key, pair => (string?)pair.Value);
        settings["Database:ConnectionString"] = "Host=localhost;Database=none;Username=none;Password=none";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        return new ServiceCollection().AddLogging().AddSamoBotCore().AddSamoBotAdapters(configuration).BuildServiceProvider();
    }

    private static CrawlPresetOptions Presets(params (string Key, string Value)[] values)
    {
        using var provider = Provider(values);
        return provider.GetRequiredService<CrawlPresetOptions>();
    }

    private static CrawlLimits Limits(params (string Key, string Value)[] values)
    {
        using var provider = Provider(values);
        return provider.GetRequiredService<CrawlLimits>();
    }

    [Fact]
    public void WithoutConfigurationTheThreeBuiltInModesExist() =>
        Presets().Modes.Keys.Should().BeEquivalentTo("page", "site", "spider");

    [Fact]
    public void AModeInTheConfigurationBecomesAPresetWithEverySettingAndTheBuiltInModesStay()
    {
        var presets = Presets(
            ("Crawler:Modes:docs:Title", "Docs"),
            ("Crawler:Modes:docs:Line", "Crawl a documentation site."),
            ("Crawler:Modes:docs:Defaults:MaxDepth", "2"),
            ("Crawler:Modes:docs:Defaults:MaxUrls", "100"),
            ("Crawler:Modes:docs:Defaults:MaxRedirects", "3"),
            ("Crawler:Modes:docs:Defaults:FollowExternalLinks", "true"),
            ("Crawler:Modes:docs:Defaults:SeedFromSitemap", "true"),
            ("Crawler:Modes:docs:Defaults:RedirectScope", "WwwVariant"),
            ("Crawler:Modes:docs:Defaults:Result", "Page"),
            ("Crawler:Modes:docs:Overridable:0", "maxDepth"));

        presets.Modes.Keys.Should().BeEquivalentTo("page", "site", "spider", "docs");
        var docs = presets.Find("docs")!;
        (docs.Title, docs.Line).Should().Be(("Docs", "Crawl a documentation site."));
        docs.Defaults.Should().Be(new CrawlSettings
        {
            MaxDepth = 2,
            MaxUrls = 100,
            MaxRedirects = 3,
            FollowExternalLinks = true,
            SeedFromSitemap = true,
            RedirectScope = RedirectScope.WwwVariant,
            Result = ResultKind.Page
        });
        docs.Overridable.Should().BeEquivalentTo("maxDepth");
    }

    [Fact]
    public void ALimitOfTheConfigurationReplacesTheDefaultAndTheOthersStay()
    {
        var limits = Limits(("Crawler:MaxUrlsPerJob", "1200"), ("Crawler:MaxDepth", "4"));

        (limits.MaxUrlsPerJob, limits.MaxLinkLimit, limits.MaxDepth).Should().Be((1200, 10_000, 4));
    }

    [Fact]
    public void TheLimitsAreThe50000And10000And10UnlessConfigured() =>
        Limits().Should().BeEquivalentTo(new CrawlLimits { MaxUrlsPerJob = 50_000, MaxLinkLimit = 10_000, MaxDepth = 10 });

    [Fact]
    public void AModeOfTheConfigurationMergesIntoTheBuiltInModeOfTheSameName()
    {
        var spider = Presets(("Crawler:Modes:spider:Defaults:MaxUrls", "50")).Find("spider")!;

        spider.Defaults.Should().Be(new CrawlSettings { MaxDepth = 3, MaxUrls = 50, FollowExternalLinks = true });
        spider.Title.Should().Be("Spider");
    }

    [Fact]
    public void TheOverridableNamesOfTheConfigurationAreAddedToThoseOfTheBuiltInMode()
    {
        var site = Presets(("Crawler:Modes:site:Overridable:0", "followExternalLinks")).Find("site")!;

        site.Overridable.Should().BeEquivalentTo("maxDepth", "linkLimit", "followExternalLinks");
    }

    [Theory]
    [InlineData("Crawler:Modes:Bad Name:Defaults:MaxDepth", "2", "lower-case slug")]
    [InlineData("Crawler:Modes:custom:Defaults:MaxDepth", "2", "reserved")]
    [InlineData("Crawler:Modes:docs:Defaults:MaxDepth", "11", "MaxDepth must be between 0 and 10")]
    [InlineData("Crawler:Modes:docs:Overridable:0", "maxUrls", "not a setting")]
    public void AnInvalidPresetFailsTheStartWithAMessageThatNamesIt(string key, string value, string message)
    {
        var act = () => Presets((key, value));

        act.Should().Throw<OptionsValidationException>().Which.Message.Should().Contain("Crawler:Modes:").And.Contain(message);
    }
}
