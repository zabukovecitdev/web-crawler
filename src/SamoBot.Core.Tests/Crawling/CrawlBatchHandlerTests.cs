using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Crawling;

public class CrawlBatchHandlerTests
{
    [Fact]
    public async Task HandleBatchClaimsTwentyUrlsWithFiveMinuteLeaseAndCrawlsEach()
    {
        var time = new FakeTimeProvider(TestData.Now);
        var frontier = new FakeUrlFrontier(TestData.Url("https://a.example/1"), TestData.Url("https://b.example/2"));
        var gate = TestCrawling.Gate(time, new FakeRobotsSource(RobotsRules.AllowAll("x", TestData.Now, TimeSpan.FromDays(1))));
        var urlHandler = TestCrawling.Handler(time, frontier, new FakeFetcher(), gate);

        var count = await new CrawlBatchHandler(frontier, urlHandler, new InFlightHold(TimeSpan.FromSeconds(50))).HandleBatch(default);

        count.Should().Be(2);
        frontier.LastClaim.Should().Be((20, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(50)));
        frontier.Completed.Should().HaveCount(2);
    }
}
