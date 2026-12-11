using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Adapters.Postgres;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Postgres;

[Collection(PostgresDatabaseDefinition.Name)]
[Trait("Category", "Integration")]
public class CrashRecoveryTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Hold = TimeSpan.FromSeconds(50);

    private readonly FakeTimeProvider _time = new(TestData.Now);

    public Task InitializeAsync() => postgres.Reset();

    public Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task ABatchThatIsNeverCompletedIsClaimedAgainAfterTheLeaseExpires()
    {
        var job = await PostgresTestData.InsertJob(postgres.DataSource, allowedHosts: "[]");
        for (var i = 0; i < 8; i++)
        {
            await PostgresTestData.InsertUrl(postgres.DataSource, job, $"https://h{i}.example/");
        }

        var crashed = await new PostgresUrlFrontier(postgres.DataSource, _time).Claim(20, Lease, Hold, default);
        _time.Advance(Lease + TimeSpan.FromSeconds(1));
        var recovered = await new PostgresUrlFrontier(postgres.DataSource, _time).Claim(20, Lease, Hold, default);

        crashed.Should().HaveCount(8);
        recovered.Select(url => url.Id).Should().BeEquivalentTo(crashed.Select(url => url.Id));
    }
}
