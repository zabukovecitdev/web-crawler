using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SamoBot.Dashboard.Api.Authentication;
using SamoBot.Dashboard.Api.Contracts;
using SamoBot.Dashboard.Api.Controllers;
using SamoBot.Dashboard.Api.Hosting;
using SamoBot.Hosting;

namespace SamoBot.Dashboard.Tests;

public sealed class FakeGoogleTokenValidator : IGoogleTokenValidator
{
    private readonly Dictionary<string, GoogleIdentity> _tokens = new();

    public void Accept(string credential, GoogleIdentity identity) => _tokens[credential] = identity;

    public Task<GoogleIdentity?> ValidateAsync(string credential, CancellationToken cancellationToken) =>
        Task.FromResult(_tokens.GetValueOrDefault(credential));
}

public sealed class AuthTestHost : IAsyncDisposable
{
    public const string CoreKey = "core-key";

    public const string ListedOrigin = "https://dash.example";

    public const string RemoteHeader = "X-Test-Remote";

    private readonly WebApplication _app;

    private AuthTestHost(WebApplication app, FakeGoogleTokenValidator validator, FakeCoreHandler core, IConfigurationRoot configuration)
    {
        _app = app;
        Configuration = configuration;
        Validator = validator;
        Core = core;
        Client = app.GetTestClient();
    }

    public FakeGoogleTokenValidator Validator { get; }

    public FakeCoreHandler Core { get; }

    public IConfigurationRoot Configuration { get; }

    public HttpClient Client { get; }

    public static async Task<AuthTestHost> StartAsync(
        string[] emails,
        string[] domains,
        TimeProvider? time = null,
        string? environment = null,
        Dictionary<string, string?>? extraSettings = null)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = environment ?? Environments.Development });
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(Settings(emails, domains));
        builder.Configuration.AddInMemoryCollection(extraSettings ?? new Dictionary<string, string?>());
        builder.Services.AddSamoBotForwardedHeaders(builder.Configuration);
        builder.Services.AddDashboardRateLimiting(builder.Configuration);
        if (time is not null)
        {
            builder.Services.AddSingleton(time);
        }

        builder.Services.AddDashboardAuth(builder.Configuration, builder.Environment);
        var validator = new FakeGoogleTokenValidator();
        builder.Services.AddSingleton<IGoogleTokenValidator>(validator);
        var core = new FakeCoreHandler();
        builder.Services.AddCoreApiClient(builder.Configuration).ConfigurePrimaryHttpMessageHandler(() => core);
        builder.Services.AddControllers().AddApplicationPart(typeof(AuthController).Assembly);

        var app = builder.Build();
        app.Use((context, next) =>
        {
            if (context.Request.Headers.TryGetValue(RemoteHeader, out var peer))
            {
                context.Connection.RemoteIpAddress = IPAddress.Parse(peer.ToString());
            }

            return next(context);
        });
        app.UseSamoBotForwardedHeaders(builder.Configuration);
        app.UseAuthentication();
        app.UseRateLimiter();
        app.UseDashboardAuthorization();
        app.MapControllers();
        app.MapPost("/api/v1/test/echo", () => Results.NoContent()).RequireAuthorization();
        await app.StartAsync();
        return new AuthTestHost(app, validator, core, builder.Configuration);
    }

    public async Task<string> SignInAsync(string credential)
    {
        var response = await Client.PostAsJsonAsync(AuthRoutes.GoogleSignIn, new GoogleSignInRequest(credential));
        response.StatusCode.Should().Be(HttpStatusCode.NoContent);
        return CookieFrom(response)!;
    }

    public static string? CookieFrom(HttpResponseMessage response) =>
        response.Headers.TryGetValues("Set-Cookie", out var values)
            ? values.FirstOrDefault(v => v.StartsWith(AuthSchemes.CookieName + "=", StringComparison.Ordinal))?.Split(';')[0]
            : null;

    public static HttpRequestMessage Request(HttpMethod method, string url, string? cookie = null, bool csrf = false)
    {
        var request = new HttpRequestMessage(method, url);
        if (cookie is not null)
        {
            request.Headers.Add("Cookie", cookie);
        }

        if (csrf)
        {
            request.Headers.Add(CsrfHeaderMiddleware.HeaderName, CsrfHeaderMiddleware.HeaderValue);
        }

        return request;
    }

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _app.DisposeAsync();
    }

    private static Dictionary<string, string?> Settings(string[] emails, string[] domains) => new()
    {
        ["CoreApi:BaseUrl"] = "http://core.test",
        ["CoreApi:Key"] = CoreKey,
        ["Google:ClientId"] = "client-id",
        ["Cors:Origins:0"] = ListedOrigin,
        ["Auth:AllowedEmailsCsv"] = string.Join(',', emails),
        ["Auth:AllowedDomainsCsv"] = string.Join(',', domains)
    };
}
