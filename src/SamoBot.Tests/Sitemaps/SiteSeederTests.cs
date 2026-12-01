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
        new() { Id = 7, Mode = mode, AllowedHosts = ["a.example"], SitemapSeededAt = seededAt };

    [Fact]
    public async Task BeginRequestsAWalkForTheHostOfASiteJobAndWaitsForIt()
    {
        await Seeder.Begin(Job(CrawlMode.Site), default);

        _sitemaps.Requested.Should().Equal("a.example");
        _seeds.Hosts.Should().BeEmpty();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task BeginSeedsAtOnceWhenTheSitemapsWereReadRecently()
    {
        _sitemaps.Fresh = true;

        await Seeder.Begin(Job(CrawlMode.Site), default);

        _seeds.Hosts.Should().Equal("a.example");
        _events.Published.Should().ContainSingle(e => e.JobId == 7 && e.EventType == CrawlEventTypes.SitemapSeeded);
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
    public async Task SeedHostPublishesOneEventPerSeededJob()
    {
        await Seeder.SeedHost("a.example", default);

        _events.Published.Should().ContainSingle(e => e.JobId == 7 && e.EventType == CrawlEventTypes.SitemapSeeded);
    }

    [Fact]
    public async Task SeedAbandonedPublishesTheEventsOfTheJobsItSeeded()
    {
        await Seeder.SeedAbandoned(default);

        _seeds.AbandonedCalls.Should().Be(1);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.SitemapSeeded);
    }
}
