using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Domain;
using SamoBot.Core.Sitemaps;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Sitemaps;

public class SiteSeedHandlerTests
{
    private const string Sitemap = "https://a.example/sitemap.xml";

    private readonly FakeTimeProvider _time = new(TestData.Now);
    private readonly FakeSitemapSource _source = new();

    private async Task<FakeSiteSeedStore> Run(CrawlJob? job, string robots = TestCrawling.OpenRobots, TimeSpan? wait = null)
    {
        var store = new FakeSiteSeedStore(job, wait);
        var handler = new SiteSeedHandler(TestCrawling.Gate(_time, robots), _source, store, _time);
        (await handler.HandleBatch(default)).Should().Be(job is null ? 0 : 1);
        store.LastLease.Should().Be(SiteSeedHandler.Lease);
        return store;
    }

    private static IEnumerable<string> Urls(FakeSiteSeedStore store) => store.Finished.Single().Urls.Select(url => url.NormalizedUrl);

    [Fact]
    public async Task WithoutASeedingJobItDoesNothing()
    {
        var store = await Run(null);

        store.Finished.Should().BeEmpty();
    }

    [Fact]
    public async Task ItAddsTheSitemapUrlsAtDepthOneUpToTheLimitOfTheJob()
    {
        _source.Serve(Sitemap, SitemapXml.UrlSet("https://a.example/", "https://a.example/1", "https://a.example/2", "https://a.example/3"));

        var store = await Run(TestJobs.Site(maxPages: 3));

        Urls(store).Should().Equal("https://a.example/1", "https://a.example/2");
        store.Finished.Single().Urls.Should().OnlyContain(url => url.Depth == 1 && url.Host == "a.example");
    }

    [Fact]
    public async Task ItFollowsASitemapIndexAndSkipsUrlsThatRobotsDisallow()
    {
        _source.Serve(Sitemap, SitemapXml.Index("https://a.example/docs.xml", "https://a.example/private/x.xml"))
            .Serve("https://a.example/docs.xml", SitemapXml.UrlSet("https://a.example/docs/1", "https://a.example/private/2"))
            .Serve("https://a.example/private/x.xml", SitemapXml.UrlSet("https://a.example/hidden"));

        var store = await Run(TestJobs.Site(), "User-agent: *\nDisallow: /private\n");

        Urls(store).Should().Equal("https://a.example/docs/1");
        _source.Downloaded.Should().NotContain("https://a.example/private/x.xml");
    }

    [Fact]
    public async Task ItUsesTheSitemapsThatRobotsListAndReservesAFetchSlotForEach()
    {
        _source.Serve("https://a.example/map.xml", SitemapXml.UrlSet("https://a.example/m"));

        var store = await Run(TestJobs.Site(), "User-agent: *\nDisallow:\nSitemap: https://a.example/map.xml\n");

        Urls(store).Should().Equal("https://a.example/m");
        _source.Downloaded.Should().Equal("https://a.example/map.xml");
        store.Reserved.Should().Equal("a.example");
    }

    [Fact]
    public async Task AMissingSitemapStartsTheJobWithItsSeedOnly()
    {
        var store = await Run(TestJobs.Site());

        store.Finished.Single().Urls.Should().BeEmpty();
    }

    [Fact]
    public async Task AJobThatCannotGrowPastItsSeedSkipsTheSitemap()
    {
        var store = await Run(TestJobs.Site(maxPages: 1));

        store.Finished.Single().Urls.Should().BeEmpty();
        _source.Downloaded.Should().BeEmpty();
    }

    [Fact]
    public async Task ItWaitsForTheHostDelayBeforeADownload()
    {
        _source.Serve(Sitemap, SitemapXml.UrlSet("https://a.example/1"));
        var store = new FakeSiteSeedStore(TestJobs.Site(), TimeSpan.FromSeconds(3));
        var handler = new SiteSeedHandler(TestCrawling.Gate(_time), _source, store, _time);

        var running = handler.HandleBatch(default);
        await Task.Delay(50);
        _source.Downloaded.Should().BeEmpty();
        _time.Advance(TimeSpan.FromSeconds(3));
        await running;

        _source.Downloaded.Should().Equal(Sitemap);
    }
}
