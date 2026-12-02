using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using SamoBot.Adapters;
using SamoBot.Core;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Composition;

public class CrawlPresetsConfigurationTests
{
    private static CrawlPresets Presets(params (string Key, string Value)[] values)
    {
        var settings = values.ToDictionary(pair => pair.Key, pair => (string?)pair.Value);
        settings["Database:ConnectionString"] = "Host=localhost;Database=none;Username=none;Password=none";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        using var provider = new ServiceCollection().AddLogging().AddSamoBotCore().AddSamoBotAdapters(configuration).BuildServiceProvider();
        return provider.GetRequiredService<CrawlPresets>();
    }

    [Fact]
    public void WithoutConfigurationTheThreeBuiltInModesExist() =>
        Presets().Modes.Keys.Should().BeEquivalentTo("page", "site", "spider");

    [Fact]
    public void AModeInTheConfigurationBecomesAPresetAndTheBuiltInModesStay()
    {
        var presets = Presets(
            ("Crawler:Modes:docs:MaxDepth", "2"),
            ("Crawler:Modes:docs:MaxUrls", "100"),
            ("Crawler:Modes:docs:SeedFromSitemap", "true"),
            ("Crawler:Modes:docs:RedirectScope", "WwwVariant"));

        presets.Modes.Keys.Should().BeEquivalentTo("page", "site", "spider", "docs");
        presets.Find("docs")!.ToSettings().Should().Be(new CrawlSettings(2, 100, false, true, RedirectScope.WwwVariant));
    }

    [Fact]
    public void TheUrlLimitOfAJobIs50000UnlessConfigured()
    {
        Presets().MaxUrlsPerJob.Should().Be(50_000);
        Presets(("Crawler:MaxUrlsPerJob", "1200")).MaxUrlsPerJob.Should().Be(1200);
    }

    [Fact]
    public void AModeInTheConfigurationMayChangeABuiltInPreset()
    {
        var presets = Presets(("Crawler:Modes:spider:MaxUrls", "50"));

        presets.Find("spider")!.MaxUrls.Should().Be(50);
    }
}
