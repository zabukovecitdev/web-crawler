using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Sitemaps;

public class SiteSeederTests
{
    private readonly FakeSitemapStore _sitemaps = new();
    private readonly FakeSiteSeedStore _seeds = new() { Seeded = [new SiteSeeded(7, 12)] };
    private readonly FakeEventPublisher _events = new();

    private SiteSeeder Seeder => new(_sitemaps, _seeds, _events);

    private static CrawlJob Job(CrawlMode mode, DateTimeOffset? seededAt = null) =>
        new() { Id = 7, Mode = mode, AllowedHosts = ["a.example", "www.a.example"], SitemapSeededAt = seededAt };

    [Fact]
    public async Task BeginRequestsAWalkForEveryAllowedHostAndNeverSeedsInTheRequest()
    {
        await Seeder.Begin(Job(CrawlMode.Site), default);

        _sitemaps.Requested.Should().Equal("a.example", "www.a.example");
        _seeds.Calls.Should().Be(0);
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task BeginDoesNotSeedWhenTheSitemapsWereReadRecentlyEither()
    {
        _sitemaps.Fresh = true;

        await Seeder.Begin(Job(CrawlMode.Site), default);

        _seeds.Calls.Should().Be(0);
        _events.Published.Should().BeEmpty();
    }

    [Theory]
    [InlineData(CrawlMode.Page, false)]
    [InlineData(CrawlMode.Spider, false)]
    [InlineData(CrawlMode.Site, true)]
    public async Task BeginIgnoresJobsThatAreNotUnseededSiteJobs(CrawlMode mode, bool seeded)
    {
        await Seeder.Begin(Job(mode, seeded ? TestData.Now : null), default);

        _sitemaps.Requested.Should().BeEmpty();
    }

    [Fact]
    public async Task SeedReadyPublishesOneEventPerSeededJob()
    {
        await Seeder.SeedReady(default);

        _seeds.Calls.Should().Be(1);
        _events.Published.Should().ContainSingle(e => e.JobId == 7 && e.EventType == CrawlEventTypes.SitemapSeeded);
    }
}
