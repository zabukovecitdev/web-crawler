namespace SamoBot.Core.Domain;

public sealed class CrawlLimits
{
    public const string SectionName = "Crawler";

    public int MaxPagesPerJob { get; set; } = 5_000;
    public int DefaultSitePages { get; set; } = 100;
    public int MaxDepth { get; set; } = 10;
    public int DefaultSiteDepth { get; set; } = 5;
    public int RetentionDays { get; set; } = 7;
    public int MaxActiveJobsPerClient { get; set; } = 5;

    public TimeSpan Retention => TimeSpan.FromDays(RetentionDays);
}
