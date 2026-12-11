using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using SamoBot.Core.Adapters.Html;
using SamoBot.Core.Adapters.Markdown;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public static class TestCrawling
{
    public const string OpenRobots = "User-agent: *\nDisallow:\n";

    public static PageProcessor Processor(TimeProvider time, IMarkdownConverter? markdown = null) => new(
        new HtmlAgilityPackParser(),
        markdown ?? new ReverseMarkdownConverter(),
        TestDirectives.Contexts,
        TestDirectives.Policies,
        TestDirectives.Links,
        time);

    public static RobotsGate Gate(TimeProvider time, IRobotsSource source) =>
        new(new MemoryCache(Options.Create(new MemoryCacheOptions())), new FakeRobotsStore(), source, time);

    public static RobotsGate Gate(TimeProvider time, string robots = OpenRobots) =>
        Gate(time, new FakeRobotsSource(new RobotsRules("a.example", robots, TestData.Now, TestData.Now.AddDays(1))));

    public static CrawlUrlHandler Handler(TimeProvider time, IUrlFrontier frontier, IFetcher fetcher, RobotsGate gate) =>
        new(gate, fetcher, new FetchRecorder(frontier, Processor(time), new PolitenessPolicy(TimeSpan.FromSeconds(60)), time));
}
