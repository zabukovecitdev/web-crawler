using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SamoBot.Core.Api.Authentication;
using SamoBot.Core.Api.Controllers;
using SamoBot.Core.Api.Hosting;
using SamoBot.Hosting;

namespace SamoBot.Core.Tests.Api;

public sealed class AuthTestHost : IAsyncDisposable
{
    public const string ApiKey = "test-key";

    public const string RemoteHeader = "X-Test-Remote";

    public const string ProtectedPath = "/api/v1/test/protected";

    private readonly WebApplication _app;

    private AuthTestHost(WebApplication app)
    {
        _app = app;
        Client = app.GetTestClient();
    }

    public HttpClient Client { get; }

    public static async Task<AuthTestHost> StartAsync(
        Dictionary<string, string?>? extraSettings = null,
        string? environment = null)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = environment ?? Environments.Development });
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["Api:Key"] = ApiKey });
        builder.Configuration.AddInMemoryCollection(extraSettings ?? new Dictionary<string, string?>());
        builder.Services.AddSamoBotForwardedHeaders(builder.Configuration);
        builder.Services.AddSamoBotRateLimiting(builder.Configuration);
        builder.Services.AddSamoBotAuth(builder.Configuration);
        builder.Services.AddControllers().AddApplicationPart(typeof(CrawlsController).Assembly);

        var app = builder.Build();
        app.Use((context, next) =>
        {
            if (context.Request.Headers.TryGetValue(RemoteHeader, out var peer))
            {
                context.Connection.RemoteIpAddress = System.Net.IPAddress.Parse(peer.ToString());
            }

            return next(context);
        });
        app.UseSamoBotForwardedHeaders(builder.Configuration);
        app.UseSamoBotAuthentication();
        app.UseSamoBotRateLimiting();
        app.UseSamoBotAuthorization();
        app.MapControllers();
        app.MapGet(ProtectedPath, () => Results.Ok()).RequireAuthorization();
        app.MapGet("/hubs/test", () => Results.NoContent());
        await app.StartAsync();
        return new AuthTestHost(app);
    }

    public static HttpRequestMessage Request(HttpMethod method, string url) => new(method, url);

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _app.DisposeAsync();
    }
}
