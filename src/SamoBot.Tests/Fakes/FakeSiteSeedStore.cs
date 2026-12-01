using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Tests.Fakes;

public sealed class FakeSiteSeedStore : ISiteSeedStore
{
    public List<string> Hosts { get; } = [];
    public int AbandonedCalls { get; private set; }
    public IReadOnlyList<SiteSeeded> Seeded { get; set; } = [];

    public Task<IReadOnlyList<SiteSeeded>> SeedHost(string host, CancellationToken ct)
    {
        Hosts.Add(host);
        return Task.FromResult(Seeded);
    }

    public Task<IReadOnlyList<SiteSeeded>> SeedAbandoned(int maxAttempts, CancellationToken ct)
    {
        AbandonedCalls++;
        return Task.FromResult(Seeded);
    }
}
