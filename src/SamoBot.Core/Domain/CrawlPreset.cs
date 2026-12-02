namespace SamoBot.Core.Domain;

public sealed class CrawlPreset
{
    public string Title { get; set; } = string.Empty;
    public string Line { get; set; } = string.Empty;
    public CrawlSettings Defaults { get; set; } = new();
    public HashSet<string> Overridable { get; set; } = OverridableSettings.Set();
}
