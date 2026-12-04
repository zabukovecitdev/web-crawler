using FluentMigrator.Runner;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using SamoBot.Migrations.Migrations;
using Testcontainers.PostgreSql;

namespace SamoBot.Tests.Postgres;

public sealed class PostgresFixture : IAsyncLifetime
{
    public const string ExistingDatabaseVariable = "SAMOBOT_TEST_POSTGRES";

    private readonly string? _existing = Environment.GetEnvironmentVariable(ExistingDatabaseVariable);
    private PostgreSqlContainer? _container;

    public NpgsqlDataSource DataSource { get; private set; } = null!;

    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        ConnectionString = string.IsNullOrWhiteSpace(_existing) ? await StartContainer() : _existing;
        var connectionString = ConnectionString;

        using var provider = new ServiceCollection()
            .AddFluentMigratorCore()
            .ConfigureRunner(runner => runner
                .AddPostgres()
                .WithGlobalConnectionString(connectionString)
                .ScanIn(typeof(RedesignFrontier).Assembly).For.Migrations())
            .BuildServiceProvider();
        provider.GetRequiredService<IMigrationRunner>().MigrateUp();

        DataSource = NpgsqlDataSource.Create(connectionString);
    }

    public async Task DisposeAsync()
    {
        await DataSource.DisposeAsync();
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    private async Task<string> StartContainer()
    {
        _container = new PostgreSqlBuilder().WithImage("postgres:16").Build();
        await _container.StartAsync();
        return _container.GetConnectionString();
    }

    public async Task Reset()
    {
        await using var command = DataSource.CreateCommand(
            """TRUNCATE "CrawlJobs", "DiscoveredUrls", "UrlFetches", "ParsedDocuments", "Hosts", "RobotsTxt", "CrawlJobEvents", "SitemapRequests", "SitemapFiles", "SitemapUrls" RESTART IDENTITY CASCADE""");
        await command.ExecuteNonQueryAsync();
    }
}

[CollectionDefinition(Name)]
public sealed class PostgresDatabaseDefinition : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Postgres";
}
