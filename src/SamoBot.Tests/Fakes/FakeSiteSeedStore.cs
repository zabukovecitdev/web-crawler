using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Tests.Fakes;

public sealed class FakeSiteSeedStore : ISiteSeedStore
{
    public int Calls { get; private set; }
    public IReadOnlyList<SiteSeeded> Seeded { get; set; } = [];

    public Task<IReadOnlyList<SiteSeeded>> SeedReady(int maxAttempts, CancellationToken ct)
    {
        Calls++;
        return Task.FromResult(Seeded);
    }
}
