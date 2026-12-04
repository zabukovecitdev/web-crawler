using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using SamoBot.Adapters;
using SamoBot.Adapters.Http;
using SamoBot.Core;
using SamoBot.Core.Crawling;
using SamoBot.Core.Indexing;
using SamoBot.Core.Jobs;
using SamoBot.Core.Parsing;
using SamoBot.Core.Sitemaps;
using SamoBot.Hosting;
using SamoBot.Worker;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSamoBotCore();
builder.Services.AddSamoBotAdapters(builder.Configuration);
builder.Services.AddSingleton<LoopHeartbeats>();
builder.Services.AddSamoBotHealth().AddCheck<LoopHeartbeatCheck>("loops", tags: [HealthExtensions.LiveTag]);

builder.Services.AddHostedService<PollingWorker<CrawlBatchHandler>>();
builder.Services.AddHostedService<PollingWorker<ParseBatchHandler>>();
builder.Services.AddHostedService<PollingWorker<IndexBatchHandler>>();
builder.Services.AddHostedService<PollingWorker<JobCompletionHandler>>();
builder.Services.AddHostedService<PollingWorker<SitemapBatchHandler>>();
builder.Services.AddHostedService<PollingWorker<SiteSeedBatchHandler>>();

var app = builder.Build();
app.Services.LogIfPrivateAddressesAllowed();
app.MapSamoBotHealth();
await app.RunAsync();
