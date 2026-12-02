using SamoBot.Core.Domain;

namespace SamoBot.Tests.Fakes;

public static class TestPresets
{
    public static CrawlPresetOptions Fresh() => new();

    public static CrawlSettings Settings(string mode) => Fresh().Find(mode)!.Defaults;

    public static NewCrawlJob Job(string mode, string url = "https://a.example/") =>
        new(null, [url], false, mode, Settings(mode));
}
