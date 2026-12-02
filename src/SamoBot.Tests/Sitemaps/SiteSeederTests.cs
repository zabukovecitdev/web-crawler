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

    [Fact]
    public async Task ReconcileRequestsTheWaitingHostsWithTheFreshnessOfADayBeforeItSeeds()
    {
        await Seeder.Reconcile(default);

        _sitemaps.Requested.Should().Equal(SiteSeeder.FreshFor);
        _seeds.Calls.Should().Be(1);
    }

    [Fact]
    public async Task ReconcilePublishesOneEventPerSeededJobAndReturnsTheirNumber()
    {
        var seeded = await Seeder.Reconcile(default);

        seeded.Should().Be(1);
        _events.Published.Should().ContainSingle(e => e.JobId == 7 && e.EventType == CrawlEventTypes.SitemapSeeded);
    }

    [Fact]
    public async Task ReconcileWithNothingToSeedPublishesNothingAndReturnsZero()
    {
        _seeds.Seeded = [];

        (await Seeder.Reconcile(default)).Should().Be(0);
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task TheSeedBatchHandlerRunsTheReconcilerOnEveryBatch()
    {
        var handler = new SiteSeedBatchHandler(Seeder);

        (await handler.HandleBatch(default)).Should().Be(1);
        await handler.HandleBatch(default);

        _seeds.Calls.Should().Be(2);
    }
}
