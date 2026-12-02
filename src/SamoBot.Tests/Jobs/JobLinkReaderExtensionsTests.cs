using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Jobs;

public class JobLinkReaderExtensionsTests
{
    private readonly FakeJobLinkReader _links = new();

    private static JobLinkFacts Link(int id) => new() { Id = id, Url = $"https://a.example/{id}", State = LinkState.Indexed };

    private Task<JobLinkFacts?> Final(CrawlSettings settings, CrawlJobStatus status = CrawlJobStatus.Completed) =>
        _links.FinalLink(TestJobs.From(settings, status), default);

    [Fact]
    public async Task AJobThatShowsAPageLooksAtNoMoreLinksThanItsRedirectBudgetAndOne()
    {
        await Final(TestPresets.Settings("page") with { MaxRedirects = 3 });

        _links.LastQuery!.Limit.Should().Be(4);
    }

    [Fact]
    public async Task AJobThatShowsAPageReturnsTheLastLinkOfItsRedirectChain()
    {
        _links.Links.AddRange([Link(1), Link(2), Link(3)]);

        (await Final(TestPresets.Settings("page")))!.Id.Should().Be(3);
    }

    [Fact]
    public async Task AJobThatShowsProgressReturnsALoneLinkAndNothingWhenThereAreSeveral()
    {
        var settings = TestPresets.Settings("site") with { MaxDepth = 0 };
        _links.Links.Add(Link(1));

        (await Final(settings))!.Id.Should().Be(1);

        _links.Links.Add(Link(2));
        (await Final(settings)).Should().BeNull();
        _links.LastQuery!.Limit.Should().Be(2);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Running)]
    [InlineData(CrawlJobStatus.Pending)]
    public async Task AJobThatIsNotFinishedHasNoFinalLink(CrawlJobStatus status)
    {
        _links.Links.Add(Link(1));

        (await Final(TestPresets.Settings("page"), status)).Should().BeNull();
    }
}
