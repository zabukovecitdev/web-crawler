using System.Net;
using FluentAssertions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using SamoBot.Core.Api.Hosting;
using SamoBot.Hosting;
using SamoBot.Core.Tests.Postgres;

namespace SamoBot.Core.Tests.Api;

public static class HealthTestHost
{
    public const string UnreachablePostgres = "Host=127.0.0.1;Port=1;Database=none;Username=none;Password=none;Timeout=2";

    public static async Task<WebApplication> StartAsync(string connectionString)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RateLimiting:AnonymousPermitsPerMinute"] = "5"
        });
        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
        builder.Services.AddSamoBotRateLimiting(builder.Configuration);
        builder.Services.AddSamoBotHealth();

        var app = builder.Build();
        app.UseSamoBotRateLimiting();
        app.MapSamoBotHealth();
        await app.StartAsync();
        return app;
    }

    public static async Task<(HttpStatusCode Status, string Body)> Get(this WebApplication app, string route)
    {
        using var response = await app.GetTestClient().GetAsync(route);
        return (response.StatusCode, await response.Content.ReadAsStringAsync());
    }
}

public class HealthEndpointTests
{
    [Theory]
    [InlineData(HealthExtensions.Live)]
    [InlineData(HealthExtensions.Startup)]
    public async Task LivenessAndStartupDoNotDependOnPostgres(string route)
    {
        await using var app = await HealthTestHost.StartAsync(HealthTestHost.UnreachablePostgres);

        (await app.Get(route)).Should().Be((HttpStatusCode.OK, "Healthy"));
    }

    [Fact]
    public async Task ReadinessFailsWhenPostgresDoesNotAnswerAndShowsOnlyTheStatus()
    {
        await using var app = await HealthTestHost.StartAsync(HealthTestHost.UnreachablePostgres);

        (await app.Get(HealthExtensions.Ready)).Should().Be((HttpStatusCode.ServiceUnavailable, "Unhealthy"));
    }

    [Fact]
    public async Task ProbesAreNeverRateLimited()
    {
        await using var app = await HealthTestHost.StartAsync(HealthTestHost.UnreachablePostgres);

        for (var i = 0; i < 20; i++)
        {
            (await app.Get(HealthExtensions.Live)).Status.Should().Be(HttpStatusCode.OK);
        }
    }
}

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class HealthEndpointPostgresTests(PostgresFixture postgres)
{
    [Fact]
    public async Task ReadinessPassesWhenPostgresAnswers()
    {
        await using var app = await HealthTestHost.StartAsync(postgres.ConnectionString);

        (await app.Get(HealthExtensions.Ready)).Should().Be((HttpStatusCode.OK, "Healthy"));
    }
}
