using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface ISiteSeedStore
{
    Task<IReadOnlyList<SiteSeeded>> SeedReady(int maxAttempts, CancellationToken ct);
}
