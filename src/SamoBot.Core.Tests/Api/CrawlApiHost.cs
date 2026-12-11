using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Api.Authentication;
using SamoBot.Core.Api.Controllers;
using SamoBot.Core.Api.Mcp;
using SamoBot.Core.Jobs;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Api;

public sealed class CrawlApiHost : IAsyncDisposable
{
    private readonly WebApplication _app;

    private CrawlApiHost(WebApplication app, FakeCrawlJobRepository jobs, FakeCrawlResults results, FakeTimeProvider time)
    {
        _app = app;
        Jobs = jobs;
        Results = results;
        Time = time;
        Client = app.GetTestClient();
        Client.DefaultRequestHeaders.Add(ApiKeyAuthenticationHandler.HeaderName, AuthTestHost.ApiKey);
    }

    public HttpClient Client { get; }

    public FakeCrawlJobRepository Jobs { get; }

    public FakeCrawlResults Results { get; }

    public FakeTimeProvider Time { get; }

    public static async Task<CrawlApiHost> StartAsync()
    {
        var jobs = new FakeCrawlJobRepository();
        var results = new FakeCrawlResults();
        var time = new FakeTimeProvider(TestData.Now);
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = Environments.Development });
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["Api:Key"] = AuthTestHost.ApiKey });
        builder.Services.AddSamoBotAuth(builder.Configuration);
        builder.Services.AddSingleton(new CrawlService(jobs, results, TestJobs.Limits, time));
        builder.Services.AddControllers().AddApplicationPart(typeof(CrawlsController).Assembly);
        builder.Services.AddHttpContextAccessor();
        builder.Services.AddMcpServer().WithHttpTransport(options => options.Stateless = true).WithTools<CrawlTools>();

        var app = builder.Build();
        app.UseSamoBotAuthentication();
        app.UseSamoBotAuthorization();
        app.MapControllers();
        app.MapMcp("/mcp").RequireAuthorization();
        await app.StartAsync();
        return new CrawlApiHost(app, jobs, results, time);
    }

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _app.DisposeAsync();
    }
}
