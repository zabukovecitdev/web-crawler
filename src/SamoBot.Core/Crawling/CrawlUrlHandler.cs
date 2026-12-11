using SamoBot.Core.Common;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Crawling;

public sealed class CrawlUrlHandler(RobotsGate robots, IFetcher fetcher, FetchRecorder recorder)
{
    public async Task Handle(ClaimedUrl url, CancellationToken ct)
    {
        try
        {
            if (!await robots.IsAllowed(url, ct))
            {
                await recorder.RecordDisallowed(url, ct);
                return;
            }
        }
        catch (BlockedAddressException)
        {
            await Finish(url, FetchResponse.BlockedAddress(), ct);
            return;
        }

        await Finish(url, await fetcher.Fetch(url, ct), ct);
    }

    private Task Finish(ClaimedUrl url, FetchResponse response, CancellationToken ct) =>
        recorder.Record(url, response, OutcomeClassifier.Classify(response, url.FailCount), ct);
}
