namespace SamoBot.Core.Domain;

public sealed class CrawlLimits
{
    public const string SectionName = "Crawler";

    public int MaxUrlsPerJob { get; set; } = 50_000;
    public int MaxLinkLimit { get; set; } = 10_000;
    public int MaxDepth { get; set; } = 10;

    public int Cap(int? maxUrls) => Math.Min(maxUrls ?? MaxUrlsPerJob, MaxUrlsPerJob);
}
