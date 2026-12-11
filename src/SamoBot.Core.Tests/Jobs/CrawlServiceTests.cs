using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Jobs;

public class CrawlServiceTests
{
    private readonly FakeTimeProvider _time = new(TestData.Now);
    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeCrawlResults _results = new();

    private CrawlService Service() => new(_jobs, _results, TestJobs.Limits, _time);

    private static CrawlRequest Request(string url = "https://a.example/", string? scope = null, int? maxPages = null) =>
        new("conv-1", url, scope, maxPages, null);

    private Task<StartResult> Start(CrawlRequest request) => Service().Start(request, "owner", default);

    [Fact]
    public async Task StartCreatesAJobForANewConversationAndUrl()
    {
        var result = await Start(Request());

        result.Kind.Should().Be(StartKind.Created);
        result.Crawl!.Job.Url.Should().Be("https://a.example/");
        _jobs.All.Should().ContainSingle();
    }

    [Fact]
    public async Task StartWithTheSameRequestReplaysTheJob()
    {
        var first = await Start(Request());

        var again = await Start(Request());

        again.Kind.Should().Be(StartKind.Replayed);
        again.Crawl!.Job.Token.Should().Be(first.Crawl!.Job.Token);
        _jobs.All.Should().ContainSingle();
    }

    [Fact]
    public async Task StartWithOtherOptionsForTheSameKeyIsAConflictWithTheExistingJob()
    {
        var first = await Start(Request());

        var other = await Start(Request(scope: "site"));

        other.Kind.Should().Be(StartKind.Conflict);
        other.Crawl!.Job.Token.Should().Be(first.Crawl!.Job.Token);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Failed)]
    [InlineData(CrawlJobStatus.Cancelled)]
    public async Task StartAfterAFailedOrCancelledJobRetiresItAndStartsANewOne(CrawlJobStatus status)
    {
        var first = await Start(Request());
        TestJobs.WithStatus(first.Crawl!.Job, status);

        var again = await Start(Request(scope: "site"));

        again.Kind.Should().Be(StartKind.Created);
        again.Crawl!.Job.Token.Should().NotBe(first.Crawl.Job.Token);
        _jobs.Retired.Should().Equal(first.Crawl.Job.Id);
    }

    [Fact]
    public async Task StartWithTooManyActiveJobsIsRefused()
    {
        _jobs.ActiveCount = TestJobs.Limits.MaxActiveJobsPerClient;

        (await Start(Request())).Kind.Should().Be(StartKind.TooManyActive);
        _jobs.All.Should().BeEmpty();
    }

    [Fact]
    public async Task StartJustUnderTheActiveLimitIsAllowed()
    {
        _jobs.ActiveCount = TestJobs.Limits.MaxActiveJobsPerClient - 1;

        (await Start(Request())).Kind.Should().Be(StartKind.Created);
    }

    [Fact]
    public async Task StartThatLosesARaceReplaysTheWinner()
    {
        var winner = _jobs.Add(TestJobs.Page(), key: "taken");
        _jobs.Race = _ => winner;

        var result = await Start(Request());

        result.Kind.Should().Be(StartKind.Replayed);
        result.Crawl!.Job.Should().BeSameAs(winner);
    }

    [Fact]
    public async Task StartWithAnInvalidRequestReturnsTheErrors()
    {
        var result = await Start(new CrawlRequest(null, "nope", null, null, null));

        result.Kind.Should().Be(StartKind.Invalid);
        result.Errors.Should().ContainKeys("conversationId", "url");
    }

    [Fact]
    public async Task StatusOfAnUnknownCrawlIsNull() => (await Service().Status(Guid.NewGuid(), TimeSpan.Zero, default)).Should().BeNull();

    [Fact]
    public async Task StatusIncludesTheProgressAndTheFailureReason()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Failed));
        _results.CurrentProgress = new CrawlProgress { Discovered = 1, LastReason = "robots" };

        var view = await Service().Status(job.Token, TimeSpan.Zero, default);

        view!.Progress.Discovered.Should().Be(1);
        view.Error.Should().Contain("robots.txt");
    }

    [Fact]
    public async Task StatusWaitsForARunningJobUntilItIsDone()
    {
        var job = _jobs.Add(TestJobs.Page());
        var waiting = Service().Status(job.Token, TimeSpan.FromSeconds(10), default);
        _time.Advance(TimeSpan.FromSeconds(1));
        TestJobs.WithStatus(job, CrawlJobStatus.Completed);
        _time.Advance(TimeSpan.FromSeconds(1));

        var view = await waiting;

        view!.Job.Status.Should().Be(CrawlJobStatus.Completed);
    }

    [Fact]
    public async Task StatusStopsWaitingAtTheDeadline()
    {
        var job = _jobs.Add(TestJobs.Page());
        var waiting = Service().Status(job.Token, TimeSpan.FromSeconds(2), default);
        for (var i = 0; i < 3; i++)
        {
            _time.Advance(TimeSpan.FromSeconds(1));
        }

        (await waiting)!.Job.Status.Should().Be(CrawlJobStatus.Running);
    }

    [Fact]
    public async Task ContentOfAnUnknownCrawlIsNull() =>
        (await Service().Content(new ContentRequest(Guid.NewGuid(), null, null, null, null), default)).Should().BeNull();

    [Fact]
    public async Task ContentPagesThroughEveryPageOfADoneJob()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        _results.Stored.AddRange(Enumerable.Range(1, 3).Select(i => FakeCrawlResults.Page(i)));

        var first = await Service().Content(new ContentRequest(job.Token, null, 2, null, null), default);
        var second = await Service().Content(new ContentRequest(job.Token, first!.NextCursor, 2, null, null), default);

        first.Pages.Select(page => page.Id).Should().Equal(1, 2);
        second!.Pages.Select(page => page.Id).Should().Equal(3);
        second.NextCursor.Should().BeNull();
    }

    [Fact]
    public async Task ContentOfARunningJobAlwaysGivesACursorToComeBackWith()
    {
        var job = _jobs.Add(TestJobs.Page());

        var page = await Service().Content(new ContentRequest(job.Token, null, null, null, null), default);

        page!.Pages.Should().BeEmpty();
        ContentCursor.TryDecode(page.NextCursor, out var after).Should().BeTrue();
        after.Should().Be(0);
        _results.LastPages!.Value.Limit.Should().Be(CrawlService.DefaultPageLimit);
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1000, CrawlService.MaxPageLimit)]
    public async Task ContentClampsTheLimit(int limit, int expected)
    {
        var job = _jobs.Add(TestJobs.Page());

        await Service().Content(new ContentRequest(job.Token, null, limit, null, null), default);

        _results.LastPages!.Value.Limit.Should().Be(expected);
    }

    [Fact]
    public async Task ContentWithAForeignCursorSaysSo()
    {
        var job = _jobs.Add(TestJobs.Page());

        var page = await Service().Content(new ContentRequest(job.Token, "!!!", null, null, null), default);

        page!.CursorInvalid.Should().BeTrue();
    }

    [Fact]
    public async Task ContentTrimsEachPageToMaxCharsAndMarksItTruncated()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        _results.Stored.Add(FakeCrawlResults.Page(1, "abcdef"));
        _results.Stored.Add(FakeCrawlResults.Page(2, "abc"));

        var page = await Service().Content(new ContentRequest(job.Token, null, null, null, 4), default);

        page!.Pages.Select(p => (p.Markdown, p.Truncated)).Should().Equal(("abcd", true), ("abc", false));
    }

    [Fact]
    public async Task ContentDoesNotCutASurrogatePairInHalf()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        _results.Stored.Add(FakeCrawlResults.Page(1, "ab\U0001F600cd"));

        var page = await Service().Content(new ContentRequest(job.Token, null, null, null, 3), default);

        page!.Pages.Single().Markdown.Should().Be("ab");
    }

    [Fact]
    public async Task ContentStopsBeforeTheResponseBudgetButAlwaysGivesOnePage()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        var big = new string('x', CrawlService.MaxResponseChars - 10);
        _results.Stored.Add(FakeCrawlResults.Page(1, big));
        _results.Stored.Add(FakeCrawlResults.Page(2, new string('y', 20)));

        var first = await Service().Content(new ContentRequest(job.Token, null, null, null, null), default);
        var second = await Service().Content(new ContentRequest(job.Token, first!.NextCursor, null, null, null), default);

        first.Pages.Select(p => p.Id).Should().Equal(1);
        second!.Pages.Select(p => p.Id).Should().Equal(2);
        second.NextCursor.Should().BeNull();
    }

    [Fact]
    public async Task ContentForOneUrlNormalizesItFirst()
    {
        var job = _jobs.Add(TestJobs.Page());
        _results.Stored.Add(FakeCrawlResults.Page(1, url: "https://a.example/x"));

        var page = await Service().Content(new ContentRequest(job.Token, null, null, " HTTPS://A.example/x?utm_source=y ", null), default);

        _results.LastUrl.Should().Be("https://a.example/x");
        page!.Pages.Should().ContainSingle();
        page.NextCursor.Should().BeNull();
    }

    [Fact]
    public async Task ContentForAnUnknownUrlIsEmpty()
    {
        var job = _jobs.Add(TestJobs.Page());

        var page = await Service().Content(new ContentRequest(job.Token, null, null, "not a url", null), default);

        page!.Pages.Should().BeEmpty();
        _results.LastUrl.Should().Be("not a url");
    }

    [Fact]
    public async Task CancelStopsARunningJob()
    {
        var job = _jobs.Add(TestJobs.Page());

        var view = await Service().Cancel(job.Token, default);

        view!.Job.Status.Should().Be(CrawlJobStatus.Cancelled);
        _jobs.Cancelled.Should().ContainSingle();
    }

    [Fact]
    public async Task CancelOfADoneJobChangesNothing()
    {
        var job = _jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));

        (await Service().Cancel(job.Token, default))!.Job.Status.Should().Be(CrawlJobStatus.Completed);
        _jobs.Cancelled.Should().BeEmpty();
    }

    [Fact]
    public async Task CancelOfAnUnknownCrawlIsNull() => (await Service().Cancel(Guid.NewGuid(), default)).Should().BeNull();

    [Fact]
    public async Task TheCompletionAndRetentionLoopsUseTheClock()
    {
        _jobs.FinishResult = 2;
        _jobs.DeleteResult = 3;

        (await new JobCompletionHandler(_jobs, _time).HandleBatch(default)).Should().Be(2);
        (await new RetentionHandler(_jobs, _time).HandleBatch(default)).Should().Be(3);

        _jobs.LastFinish.Should().Be(TestData.Now);
        _jobs.LastDelete.Should().Be((TestData.Now, RetentionHandler.BatchSize));
    }
}
