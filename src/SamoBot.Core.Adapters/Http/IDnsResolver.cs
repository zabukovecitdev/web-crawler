using System.Net;

namespace SamoBot.Core.Adapters.Http;

public interface IDnsResolver
{
    Task<IReadOnlyList<IPAddress>> Resolve(string host, CancellationToken ct);
}

public sealed class SystemDnsResolver : IDnsResolver
{
    public async Task<IReadOnlyList<IPAddress>> Resolve(string host, CancellationToken ct) =>
        await Dns.GetHostAddressesAsync(host, ct);
}
