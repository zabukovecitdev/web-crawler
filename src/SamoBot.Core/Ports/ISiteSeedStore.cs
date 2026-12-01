using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface ISiteSeedStore
{
    Task<IReadOnlyList<SiteSeeded>> SeedHost(string host, CancellationToken ct);

    Task<IReadOnlyList<SiteSeeded>> SeedAbandoned(int maxAttempts, CancellationToken ct);
}
