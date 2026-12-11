using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Jobs;

public class CrawlListTests
{
    private readonly FakeCrawlJobRepository _jobs = new();

    private CrawlService Service() => new(_jobs, new FakeCrawlResults(), TestJobs.Limits, new FakeTimeProvider(TestData.Now));

    private void AddJobs(int count)
    {
        for (var i = 0; i < count; i++)
        {
            _jobs.Add(TestJobs.Page($"https://a.example/{i}"));
        }
    }

    [Fact]
    public async Task ListShowsTheNewestJobsOfTheOwnerFirst()
    {
        AddJobs(3);
        _jobs.Add(CrawlJob.Create(TestJobs.Spec("https://b.example/"), "someone-else", TestData.Now, TestJobs.Limits.Retention));

        var list = await Service().List("owner", null, null, default);

        list.Jobs.Select(job => job.Url).Should().Equal("https://a.example/2", "https://a.example/1", "https://a.example/0");
        list.NextCursor.Should().BeNull();
        list.CursorInvalid.Should().BeFalse();
    }

    [Fact]
    public async Task ACursorContinuesWhereThePreviousPageStopped()
    {
        AddJobs(5);

        var first = await Service().List("owner", null, 2, default);
        var second = await Service().List("owner", first.NextCursor, 2, default);
        var third = await Service().List("owner", second.NextCursor, 2, default);

        first.Jobs.Select(job => job.Url).Should().Equal("https://a.example/4", "https://a.example/3");
        second.Jobs.Select(job => job.Url).Should().Equal("https://a.example/2", "https://a.example/1");
        third.Jobs.Select(job => job.Url).Should().Equal("https://a.example/0");
        first.NextCursor.Should().Be(ContentCursor.Encode(first.Jobs[^1].Id));
        third.NextCursor.Should().BeNull();
    }

    [Fact]
    public async Task APageThatEndsExactlyAtTheLastJobHasNoCursor()
    {
        AddJobs(2);

        (await Service().List("owner", null, 2, default)).NextCursor.Should().BeNull();
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(500, CrawlService.MaxPageLimit)]
    public async Task TheLimitIsClamped(int asked, int expected)
    {
        AddJobs(CrawlService.MaxPageLimit + 1);

        (await Service().List("owner", null, asked, default)).Jobs.Should().HaveCount(expected);
    }

    [Fact]
    public async Task WithoutALimitAPageHoldsTheDefault()
    {
        AddJobs(CrawlService.DefaultPageLimit + 1);

        (await Service().List("owner", null, null, default)).Jobs.Should().HaveCount(CrawlService.DefaultPageLimit);
    }

    [Fact]
    public async Task AForeignCursorIsInvalid()
    {
        AddJobs(1);

        var list = await Service().List("owner", "not a cursor!", null, default);

        list.CursorInvalid.Should().BeTrue();
        list.Jobs.Should().BeEmpty();
        list.NextCursor.Should().BeNull();
    }
}
