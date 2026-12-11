using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using SamoBot.Core.Adapters;
using SamoBot.Core.Adapters.Http;
using SamoBot.Core;
using SamoBot.Core.Crawling;
using SamoBot.Core.Jobs;
using SamoBot.Core.Sitemaps;
using SamoBot.Hosting;
using SamoBot.Core.Worker;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSamoBotCore();
builder.Services.AddSamoBotAdapters(builder.Configuration);
builder.Services.AddSingleton<LoopHeartbeats>();
builder.Services.AddSamoBotHealth().AddCheck<LoopHeartbeatCheck>("loops", tags: [HealthExtensions.LiveTag]);

builder.Services.AddHostedService<PollingWorker<CrawlBatchHandler>>();
builder.Services.AddHostedService<PollingWorker<SiteSeedHandler>>();
builder.Services.AddHostedService<PollingWorker<JobCompletionHandler>>();
builder.Services.AddHostedService<PollingWorker<RetentionHandler>>();

var app = builder.Build();
app.Services.LogIfPrivateAddressesAllowed();
app.MapSamoBotHealth();
await app.RunAsync();
