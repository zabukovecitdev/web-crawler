using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Crawling;

public sealed class FetchRecorder(
    IUrlFrontier frontier,
    PageProcessor processor,
    PolitenessPolicy politeness,
    TimeProvider timeProvider)
{
    public const string Robots = "robots";

    public Task Record(ClaimedUrl url, FetchResponse response, CrawlOutcome outcome, CancellationToken ct)
    {
        var update = outcome.ToUpdate(url, timeProvider.GetUtcNow()) with { Pacing = politeness.Next(url, response) };
        return frontier.Complete(url, update, PageFor(url, response, outcome), ct);
    }

    public Task RecordDisallowed(ClaimedUrl url, CancellationToken ct)
    {
        var update = new Disabled(Robots).ToUpdate(url, timeProvider.GetUtcNow());
        return frontier.Complete(url, update, null, ct);
    }

    private CrawledPage? PageFor(ClaimedUrl url, FetchResponse response, CrawlOutcome outcome)
    {
        if (outcome is not Succeeded)
        {
            return null;
        }

        return response.IsSuccess ? processor.Process(url, response) : CrawledPage.Without(response.StatusCode);
    }
}
