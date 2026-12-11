using SamoBot.Core.Domain;

namespace SamoBot.Core.Ports;

public interface IFetcher
{
    Task<FetchResponse> Fetch(ClaimedUrl url, CancellationToken ct);
}
