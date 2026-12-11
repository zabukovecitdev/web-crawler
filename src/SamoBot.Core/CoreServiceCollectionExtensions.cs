using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using SamoBot.Core.Crawling;
using SamoBot.Core.Directives;
using SamoBot.Core.Jobs;
using SamoBot.Core.Sitemaps;

namespace SamoBot.Core;

public static class CoreServiceCollectionExtensions
{
    public static IServiceCollection AddSamoBotCore(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.AddMemoryCache();

        return services
            .AddCrawlDirectives()
            .AddCrawling()
            .AddJobs();
    }

    private static IServiceCollection AddCrawling(this IServiceCollection services) => services
        .AddScoped<RobotsGate>()
        .AddScoped<PageProcessor>()
        .AddScoped<FetchRecorder>()
        .AddScoped<CrawlUrlHandler>()
        .AddScoped<CrawlBatchHandler>()
        .AddScoped<SiteSeedHandler>();

    private static IServiceCollection AddJobs(this IServiceCollection services) => services
        .AddScoped<CrawlService>()
        .AddScoped<JobCompletionHandler>()
        .AddScoped<RetentionHandler>();
}
