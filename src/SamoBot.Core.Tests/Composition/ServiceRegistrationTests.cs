using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using SamoBot.Core.Adapters;
using SamoBot.Core.Adapters.Http;
using SamoBot.Core.Adapters.Markdown;
using SamoBot.Core;
using SamoBot.Core.Common;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Ports;
using SamoBot.Core.Sitemaps;

namespace SamoBot.Core.Tests.Composition;

public class ServiceRegistrationTests
{
    private static ServiceProvider Build(Dictionary<string, string?>? extra = null)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Database:ConnectionString"] = "Host=localhost;Database=none;Username=none;Password=none"
        };
        foreach (var (key, value) in extra ?? [])
        {
            settings[key] = value;
        }

        return new ServiceCollection()
            .AddLogging()
            .AddSamoBotCore()
            .AddSamoBotAdapters(new ConfigurationBuilder().AddInMemoryCollection(settings).Build())
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
    }

    [Theory]
    [InlineData(typeof(CrawlBatchHandler))]
    [InlineData(typeof(SiteSeedHandler))]
    [InlineData(typeof(JobCompletionHandler))]
    [InlineData(typeof(RetentionHandler))]
    public async Task ResolveBuildsEachWorkLoopWithAllItsDependencies(Type type)
    {
        await using var provider = Build();
        await using var scope = provider.CreateAsyncScope();

        scope.ServiceProvider.GetRequiredService(type).Should().BeAssignableTo<IWorkHandler>();
    }

    [Fact]
    public async Task ResolveBuildsTheCrawlService()
    {
        await using var provider = Build();
        await using var scope = provider.CreateAsyncScope();

        scope.ServiceProvider.GetRequiredService<CrawlService>().Should().NotBeNull();
    }

    [Fact]
    public async Task ResolveGivesTheHttpFetcher()
    {
        await using var provider = Build();
        await using var scope = provider.CreateAsyncScope();

        scope.ServiceProvider.GetServices<IFetcher>().Should().ContainSingle().Which.Should().BeOfType<HttpFetcher>();
    }

    [Fact]
    public async Task ResolveBuildsTheMarkdownConverter()
    {
        await using var provider = Build();

        provider.GetRequiredService<IMarkdownConverter>().Should().BeOfType<ReverseMarkdownConverter>();
    }

    [Fact]
    public async Task ResolveBindsTheCrawlLimitsFromTheCrawlerSection()
    {
        await using var provider = Build(new Dictionary<string, string?> { ["Crawler:MaxPagesPerJob"] = "12", ["Crawler:RetentionDays"] = "2" });

        var limits = provider.GetRequiredService<CrawlLimits>();

        (limits.MaxPagesPerJob, limits.Retention).Should().Be((12, TimeSpan.FromDays(2)));
    }

    [Fact]
    public async Task ResolveSetsTheInFlightHoldFromTheRequestTimeout()
    {
        await using var provider = Build();

        provider.GetRequiredService<InFlightHold>().Duration.Should().Be(TimeSpan.FromSeconds(25));
    }
}
