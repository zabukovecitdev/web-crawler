using System.Collections.Concurrent;

namespace SamoBot.Core.Worker;

public sealed class LoopHeartbeats(TimeProvider timeProvider)
{
    private readonly ConcurrentDictionary<string, DateTimeOffset> _beats = new(StringComparer.Ordinal);

    public void Beat(string loop) => _beats[loop] = timeProvider.GetUtcNow();

    public void Stopped(string loop) => _beats.TryRemove(loop, out _);

    public IReadOnlyList<string> SilentSince(DateTimeOffset cutoff) =>
        _beats.Where(beat => beat.Value < cutoff).Select(beat => beat.Key).Order(StringComparer.Ordinal).ToList();
}
