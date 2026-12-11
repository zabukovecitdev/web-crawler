using System.Collections.Concurrent;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Adapters.Http;

public sealed class MemoryHostAddressCache(IHostAddressCache inner) : IHostAddressCache
{
    public const int MaxEntries = 10_000;

    private readonly ConcurrentDictionary<string, ResolvedHost?> _entries = new(StringComparer.OrdinalIgnoreCase);

    public async Task<ResolvedHost?> Find(string host, CancellationToken ct)
    {
        if (_entries.TryGetValue(host, out var known))
        {
            return known;
        }

        var found = await inner.Find(host, ct);
        Remember(host, found);
        return found;
    }

    public async Task Save(ResolvedHost resolved, CancellationToken ct)
    {
        Remember(resolved.Host, resolved);
        await inner.Save(resolved, ct);
    }

    public async Task Clear(string host, CancellationToken ct)
    {
        Remember(host, null);
        await inner.Clear(host, ct);
    }

    private void Remember(string host, ResolvedHost? value)
    {
        if (_entries.Count >= MaxEntries)
        {
            _entries.Clear();
        }

        _entries[host] = value;
    }
}
