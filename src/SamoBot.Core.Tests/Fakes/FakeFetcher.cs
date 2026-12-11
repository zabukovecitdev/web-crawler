using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeFetcher(FetchResponse? response = null) : IFetcher
{
    public List<ClaimedUrl> Fetched { get; } = [];

    public Task<FetchResponse> Fetch(ClaimedUrl url, CancellationToken ct)
    {
        Fetched.Add(url);
        return Task.FromResult(response ?? TestData.Response(200));
    }
}
