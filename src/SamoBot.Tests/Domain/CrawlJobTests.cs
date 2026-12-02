using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Domain;

public class CrawlJobTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static CrawlJob JobIn(CrawlJobStatus status)
    {
        var job = new CrawlJob { Id = 1 };
        switch (status)
        {
            case CrawlJobStatus.Running:
                job.Start(Now);
                break;
            case CrawlJobStatus.Paused:
                job.Start(Now);
                job.Pause(Now);
                break;
            case CrawlJobStatus.Completed:
                job.Complete(Now);
                break;
            case CrawlJobStatus.Cancelled:
                job.Cancel(Now);
                break;
        }

        return job;
    }

    [Fact]
    public void CreateAppliesTheRulesOfThePageMode()
    {
        var request = new NewCrawlJob(null, ["https://a.example/p"], 5, 100, false, CrawlMode.Page);

        var job = CrawlJob.Create(request, Now).Value;

        job.Mode.Should().Be(CrawlMode.Page);
        job.Settings.Should().Be(new CrawlSettings(0, CrawlModeRules.PageMaxUrls, false, false, RedirectScope.AnyHost));
        job.AllowedHosts.Should().Equal("a.example");
    }

    [Fact]
    public void CreateOfASiteJobSeedsFromTheSitemapAndAllowsTheWwwVariantOfItsHost()
    {
        var request = new NewCrawlJob(null, ["https://a.example/"], null, 900, false, CrawlMode.Site);

        var job = CrawlJob.Create(request, Now).Value;

        job.Settings.Should().Be(new CrawlSettings(null, 900, false, true, RedirectScope.WwwVariant));
    }

    [Fact]
    public void CreateOfASpiderJobFollowsExternalLinksAndKeepsTheSeedHostAllowed()
    {
        var request = new NewCrawlJob(null, ["https://a.example/"], 3, 500, false, CrawlMode.Spider);

        var job = CrawlJob.Create(request, Now).Value;

        job.Mode.Should().Be(CrawlMode.Spider);
        job.Settings.Should().Be(new CrawlSettings(3, 500, true, false, RedirectScope.SameHost));
        job.AllowedHosts.Should().Equal("a.example");
    }

    [Fact]
    public void CreateWithoutAModeMakesAJobThatStaysOnItsHosts()
    {
        var job = CrawlJob.Create(new NewCrawlJob(null, ["https://a.example/"], 3, 500, false), Now).Value;

        (job.Mode, job.Settings).Should().Be((CrawlMode.Spider, new CrawlSettings(3, 500, false, false, RedirectScope.SameHost)));
    }

    [Fact]
    public void CreateGivesEveryJobItsOwnToken()
    {
        var request = new NewCrawlJob(null, ["https://a.example/"], null, null, false);

        var first = CrawlJob.Create(request, Now).Value;
        var second = CrawlJob.Create(request, Now).Value;

        first.Token.Should().NotBeEmpty().And.NotBe(second.Token);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Pending, true)]
    [InlineData(CrawlJobStatus.Paused, true)]
    [InlineData(CrawlJobStatus.Running, false)]
    [InlineData(CrawlJobStatus.Completed, false)]
    [InlineData(CrawlJobStatus.Cancelled, false)]
    public void StartIsAllowedOnlyFromPendingOrPaused(CrawlJobStatus from, bool allowed)
    {
        var job = JobIn(from);

        job.Start(Now).IsSuccess.Should().Be(allowed);
        job.Status.Should().Be(allowed ? CrawlJobStatus.Running : from);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Completed, true)]
    [InlineData(CrawlJobStatus.Pending, false)]
    [InlineData(CrawlJobStatus.Running, false)]
    [InlineData(CrawlJobStatus.Paused, false)]
    [InlineData(CrawlJobStatus.Cancelled, false)]
    public void ReprocessIsAllowedOnlyFromCompletedAndClearsTheCompletionTime(CrawlJobStatus from, bool allowed)
    {
        var job = JobIn(from);
        var completedAt = job.CompletedAt;

        job.Reprocess(Now.AddHours(1)).IsSuccess.Should().Be(allowed);
        job.Status.Should().Be(allowed ? CrawlJobStatus.Running : from);
        job.CompletedAt.Should().Be(allowed ? null : completedAt);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Running, true)]
    [InlineData(CrawlJobStatus.Pending, false)]
    [InlineData(CrawlJobStatus.Paused, false)]
    [InlineData(CrawlJobStatus.Completed, false)]
    public void PauseIsAllowedOnlyFromRunning(CrawlJobStatus from, bool allowed)
    {
        var job = JobIn(from);

        job.Pause(Now).IsSuccess.Should().Be(allowed);
        job.Status.Should().Be(allowed ? CrawlJobStatus.Paused : from);
    }

    [Theory]
    [InlineData(CrawlJobStatus.Pending, true)]
    [InlineData(CrawlJobStatus.Running, true)]
    [InlineData(CrawlJobStatus.Paused, true)]
    [InlineData(CrawlJobStatus.Cancelled, true)]
    [InlineData(CrawlJobStatus.Completed, false)]
    public void CancelIsAllowedFromEveryStatusExceptCompleted(CrawlJobStatus from, bool allowed)
    {
        var job = JobIn(from);

        job.Cancel(Now).IsSuccess.Should().Be(allowed);
        job.Status.Should().Be(allowed ? CrawlJobStatus.Cancelled : from);
    }

    [Fact]
    public void StartSetsStartedAtOnlyOnce()
    {
        var job = JobIn(CrawlJobStatus.Paused);

        job.Start(Now.AddHours(1));

        job.StartedAt.Should().Be(Now);
        job.UpdatedAt.Should().Be(Now.AddHours(1));
    }

    [Fact]
    public void CompleteSetsStatusAndCompletedAt()
    {
        var job = JobIn(CrawlJobStatus.Running);

        job.Complete(Now.AddHours(2));

        job.Status.Should().Be(CrawlJobStatus.Completed);
        job.CompletedAt.Should().Be(Now.AddHours(2));
    }

    [Fact]
    public void ReopenKeepsAPausedJobPaused()
    {
        var job = new CrawlJob { SeedUrls = ["https://a.example/"] };
        job.Start(Now);
        job.Pause(Now);

        job.Reopen(Now, wholeJob: true).IsSuccess.Should().BeTrue();

        job.Status.Should().Be(CrawlJobStatus.Paused);
    }

    [Fact]
    public void ReopenOfAJobThatNeverStartedFails() =>
        new CrawlJob().Reopen(Now, wholeJob: true).IsFailed.Should().BeTrue();

    [Fact]
    public void ReopenOfACancelledJobRunsItAgainOnlyForTheWholeJob()
    {
        var job = new CrawlJob { SeedUrls = ["https://a.example/"] };
        job.Start(Now);
        job.Cancel(Now);

        job.Reopen(Now, wholeJob: false).IsFailed.Should().BeTrue();
        job.Reopen(Now, wholeJob: true).IsSuccess.Should().BeTrue();

        (job.Status, job.CompletedAt).Should().Be((CrawlJobStatus.Running, null));
    }

    [Fact]
    public void CancelSetsCompletedAtOnlyWhenItWorks()
    {
        var cancelled = JobIn(CrawlJobStatus.Running);
        cancelled.Cancel(Now.AddHours(1));
        var completed = JobIn(CrawlJobStatus.Completed);
        var before = completed.CompletedAt;

        completed.Cancel(Now.AddHours(1)).IsFailed.Should().BeTrue();

        cancelled.CompletedAt.Should().Be(Now.AddHours(1));
        completed.CompletedAt.Should().Be(before);
    }

    [Fact]
    public void ARefusedChangeNamesTheStatuses() =>
        JobIn(CrawlJobStatus.Pending).Pause(Now).Errors[0].Message.Should().Be("A job in status Pending cannot change to Paused.");

    [Fact]
    public void CreateWithoutAValidSeedSaysSo() =>
        CrawlJob.Create(new NewCrawlJob(null, ["", "not a url"], null, null, false), Now).Errors[0].Message
            .Should().Be("At least one valid seed URL is required.");

    [Fact]
    public void ReopenSaysWhyItIsRefused()
    {
        new CrawlJob().Reopen(Now, wholeJob: true).Errors[0].Message.Should().Be("The crawl has not started yet.");
        var cancelled = JobIn(CrawlJobStatus.Cancelled);

        cancelled.Reopen(Now, wholeJob: false).Errors[0].Message.Should().Be(
            "This crawl was cancelled. Start a new crawl for this link, or recrawl the whole job.");
    }
}
