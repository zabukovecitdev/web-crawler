using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using SamoBot.Core.Adapters.Html;
using SamoBot.Core.Adapters.Http;
using SamoBot.Core.Adapters.Markdown;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters;

public static class AdaptersServiceCollectionExtensions
{
    public static IServiceCollection AddSamoBotAdapters(this IServiceCollection services, IConfiguration configuration) => services
        .AddSamoBotPostgres(configuration)
        .AddPostgresAdapters()
        .AddFetchers(configuration)
        .AddCrawlLimits(configuration)
        .AddSingleton<IPageParser, HtmlAgilityPackParser>()
        .AddSingleton<IMarkdownConverter, ReverseMarkdownConverter>();

    private static IServiceCollection AddPostgresAdapters(this IServiceCollection services) => services
        .AddSingleton<IUrlFrontier, PostgresUrlFrontier>()
        .AddSingleton<ICrawlJobRepository, PostgresCrawlJobRepository>()
        .AddSingleton<ICrawlResults, PostgresCrawlResults>()
        .AddSingleton<IRobotsStore, PostgresRobotsStore>()
        .AddSingleton<ISiteSeedStore, PostgresSiteSeedStore>()
        .AddSingleton<IHostAddressCache>(provider => new MemoryHostAddressCache(ActivatorUtilities.CreateInstance<PostgresHostAddressCache>(provider)));

    private static IServiceCollection AddCrawlLimits(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<CrawlLimits>(configuration.GetSection(CrawlLimits.SectionName));
        return services.AddSingleton(provider => provider.GetRequiredService<IOptions<CrawlLimits>>().Value);
    }

    private static IServiceCollection AddFetchers(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddSafeNetwork(configuration);
        services.AddSingleton(provider => new PolitenessPolicy(
            TimeSpan.FromSeconds(provider.GetRequiredService<IOptions<CrawlerNetworkOptions>>().Value.MaxAdaptiveDelaySeconds)));
        services.AddSingleton(InFlightHoldFrom);
        services.AddSafeHttpClient<HttpFetcher>(followRedirects: false);
        services.AddSafeHttpClient<HttpRobotsSource>(followRedirects: true);
        services.AddSafeHttpClient<HttpSitemapSource>(followRedirects: false, decompress: false);

        services.AddTransient<IFetcher>(provider => provider.GetRequiredService<HttpFetcher>());
        services.AddTransient<ISitemapSource>(provider => provider.GetRequiredService<HttpSitemapSource>());
        return services.AddTransient<IRobotsSource>(provider => provider.GetRequiredService<HttpRobotsSource>());
    }

    private static InFlightHold InFlightHoldFrom(IServiceProvider provider)
    {
        var network = provider.GetRequiredService<IOptions<CrawlerNetworkOptions>>().Value;
        return InFlightHold.Calculate(
            TimeSpan.FromSeconds(network.RequestTimeoutSeconds),
            TimeSpan.FromSeconds(network.InFlightMarginSeconds),
            CrawlBatchHandler.Lease);
    }
}
