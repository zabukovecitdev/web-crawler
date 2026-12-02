using SamoBot.Core.Domain;

namespace SamoBot.Tests.Fakes;

public static class TestPresets
{
    public static NewCrawlJob Job(string mode, string url = "https://a.example/") =>
        new(null, [url], false, mode, new CrawlPresets().Find(mode)!.ToSettings());
}
