namespace SamoBot.Core.Domain;

public enum CrawlJobStatus
{
    Seeding,
    Running,
    Completed,
    Failed,
    Cancelled
}

public static class CrawlJobStatuses
{
    public static bool IsDone(this CrawlJobStatus status) =>
        status is CrawlJobStatus.Completed or CrawlJobStatus.Failed or CrawlJobStatus.Cancelled;

    public static bool IsActive(this CrawlJobStatus status) => !status.IsDone();

    public static string Word(this CrawlJobStatus status) => status.ToString().ToLowerInvariant();
}
