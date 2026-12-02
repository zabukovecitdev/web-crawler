using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Sitemaps;
using SamoBot.Tests.Fakes;

namespace SamoBot.Tests.Jobs;

public class CrawlJobServiceTests
{
    private readonly FakeCrawlJobRepository _jobs = new();
    private readonly FakeUrlFrontier _frontier = new();
    private readonly FakeEventPublisher _events = new();
    private readonly FakeSitemapStore _sitemaps = new();
    private readonly FakeSiteSeedStore _seeds = new();
    private readonly SiteSeeder _seeding;
    private readonly CrawlJobService _service;

    public CrawlJobServiceTests()
    {
        _seeding = new SiteSeeder(_sitemaps, _seeds, _events);
        _service = new CrawlJobService(_jobs, _frontier, _events, _seeding, new FakeTimeProvider(TestData.Now), new CrawlLimits { MaxUrlsPerJob = 1000 });
    }

    private static NewCrawlJob Request(params string[] seeds) => NewCrawlJob.Custom(null, seeds, 2, 100, false);

    private CrawlJob AddJob(CrawlJobStatus status = CrawlJobStatus.Pending)
    {
        var job = new CrawlJob { Id = 5, SeedUrls = ["https://a.example/start", "not a url"], AllowedHosts = ["a.example"] };
        if (status is CrawlJobStatus.Running)
        {
            job.Start(TestData.Now);
        }

        if (status is CrawlJobStatus.Completed)
        {
            job.Complete(TestData.Now);
        }

        _jobs.Add(job);
        return job;
    }

    [Fact]
    public async Task CreateInsertsPendingJobAndPublishesEvent()
    {
        var result = await _service.Create(Request("https://A.example/start", "https://b.example/"), default);

        result.IsSuccess.Should().BeTrue();
        result.Value.Status.Should().Be(CrawlJobStatus.Pending);
        result.Value.AllowedHosts.Should().Equal("a.example", "b.example");
        _events.Published.Should().ContainSingle(e => e.JobId == 42 && e.EventType == CrawlEventTypes.JobCreated);
    }

    [Fact]
    public async Task CreateLimitsAJobWithoutAUrlLimitToTheServerLimit()
    {
        var result = await _service.Create(NewCrawlJob.Custom(null, ["https://a.example/"], null, null, false), default);

        result.Value.Settings.MaxUrls.Should().Be(1000);
    }

    [Fact]
    public async Task CreateKeepsTheUrlLimitOfAJobThatIsUnderTheServerLimit()
    {
        var result = await _service.Create(NewCrawlJob.Custom(null, ["https://a.example/"], null, 500, false), default);

        result.Value.Settings.MaxUrls.Should().Be(500);
    }

    [Fact]
    public async Task CreateCapsTheUrlLimitOfAJobAtTheServerLimit()
    {
        var result = await _service.Create(NewCrawlJob.Custom(null, ["https://a.example/"], null, 5000, false), default);

        result.Value.Settings.MaxUrls.Should().Be(1000);
    }

    [Fact]
    public async Task CreateOfAPresetJobCapsItsUrlLimitToo()
    {
        var request = TestPresets.Job("spider") with { Settings = TestPresets.Settings("spider") with { MaxUrls = 4000 } };

        var result = await _service.Create(request, default);

        result.Value.Settings.MaxUrls.Should().Be(1000);
    }

    [Fact]
    public async Task CreateAndStartCancelsTheInsertedJobWhenStartingFails()
    {
        _frontier.AddSeedsFails = true;

        var act = () => _service.CreateAndStart(Request("https://a.example/"), default);

        await act.Should().ThrowAsync<InvalidOperationException>();
        _jobs.Saved.Should().ContainSingle().Which.Status.Should().Be(CrawlJobStatus.Cancelled);
    }

    [Fact]
    public async Task CreateWithoutValidSeedFailsAndInsertsNothing()
    {
        var result = await _service.Create(Request("", "not a url"), default);

        result.IsFailed.Should().BeTrue();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task StartAddsNormalizedSeedsSavesRunningJobAndPublishes()
    {
        var job = AddJob();

        var result = await _service.Start(5, default);

        result.IsSuccess.Should().BeTrue();
        job.Status.Should().Be(CrawlJobStatus.Running);
        _frontier.AddedSeeds.Should().ContainSingle().Which.Seeds.Should()
            .Equal(new NewUrl(5, "https://a.example/start", "https://a.example/start", "a.example", 0, IsSeed: true));
        _jobs.Saved.Should().Equal(job);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobStarted);
    }

    [Fact]
    public async Task StartOfASiteJobRequestsASitemapWalkForItsHost()
    {
        _jobs.Add(new CrawlJob { Id = 5, Settings = new CrawlSettings { SeedFromSitemap = true }, SeedUrls = ["https://a.example/"], AllowedHosts = ["a.example"] });

        await _service.Start(5, default);

        _sitemaps.Requested.Should().Equal("a.example");
    }

    [Fact]
    public async Task StartOfASiteJobWithFreshSitemapsStillSeedsNothingInTheRequest()
    {
        _sitemaps.Fresh = true;
        _jobs.Add(new CrawlJob { Id = 5, Settings = new CrawlSettings { SeedFromSitemap = true }, SeedUrls = ["https://a.example/"], AllowedHosts = ["a.example"] });

        await _service.Start(5, default);

        _seeds.Calls.Should().Be(0);
        _events.Published.Should().NotContain(e => e.EventType == CrawlEventTypes.SitemapSeeded);
    }

    [Fact]
    public async Task StartOfASpiderJobRequestsNoSitemapWalk()
    {
        AddJob();

        await _service.Start(5, default);

        _sitemaps.Requested.Should().BeEmpty();
    }

    [Fact]
    public async Task StartOfUnknownJobFails()
    {
        (await _service.Start(99, default)).IsFailed.Should().BeTrue();
    }

    [Fact]
    public async Task StartOfRunningJobFailsWithoutSideEffects()
    {
        AddJob(CrawlJobStatus.Running);

        var result = await _service.Start(5, default);

        result.IsFailed.Should().BeTrue();
        _frontier.AddedSeeds.Should().BeEmpty();
        _jobs.Saved.Should().BeEmpty();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task PauseOfRunningJobSavesAndPublishes()
    {
        var job = AddJob(CrawlJobStatus.Running);

        var result = await _service.Pause(5, default);

        result.IsSuccess.Should().BeTrue();
        job.Status.Should().Be(CrawlJobStatus.Paused);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobPaused);
    }

    [Fact]
    public async Task PauseOfPendingJobFailsWithoutSaving()
    {
        AddJob();

        (await _service.Pause(5, default)).IsFailed.Should().BeTrue();

        _jobs.Saved.Should().BeEmpty();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task ReprocessRequeuesTheStoredTypesSavesRunningJobAndPublishes()
    {
        var job = AddJob(CrawlJobStatus.Completed);

        var result = await _service.Reprocess(5, default);

        result.IsSuccess.Should().BeTrue();
        job.Status.Should().Be(CrawlJobStatus.Running);
        _frontier.Reprocessed.Should().ContainSingle(r => r.JobId == 5 && r.MediaTypes == StoredMediaTypes.All);
        _jobs.Saved.Should().ContainSingle();
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobStarted);
    }

    [Fact]
    public async Task ReprocessOfARunningJobFailsWithoutRequeueing()
    {
        AddJob(CrawlJobStatus.Running);

        (await _service.Reprocess(5, default)).IsFailed.Should().BeTrue();

        _frontier.Reprocessed.Should().BeEmpty();
        _jobs.Saved.Should().BeEmpty();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task CancelSavesAndPublishes()
    {
        var job = AddJob(CrawlJobStatus.Running);

        var result = await _service.Cancel(5, default);

        result.IsSuccess.Should().BeTrue();
        job.Status.Should().Be(CrawlJobStatus.Cancelled);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobCancelled);
    }

    [Fact]
    public async Task CreateKeepsANonDefaultPortInTheAllowedHost()
    {
        var result = await _service.Create(Request("http://example.com:5000/start"), default);

        result.Value.AllowedHosts.Should().Equal("example.com:5000");
    }

    [Theory]
    [InlineData("http://localhost/")]
    [InlineData("http://169.254.169.254/")]
    [InlineData("https://user:pw@a.example/")]
    [InlineData("ftp://a.example/")]
    public async Task CreateRejectsUnsafeSeedsWithoutStoringAnything(string seed)
    {
        var result = await _service.Create(Request("https://ok.example/", seed), default);

        result.IsFailed.Should().BeTrue();
        result.Errors.Should().ContainSingle().Which.Message.Should().StartWith("Seed URL 2:");
        _events.Published.Should().BeEmpty();
        _jobs.Saved.Should().BeEmpty();
    }

    [Fact]
    public async Task CreateAndStartAddsSeedsAndPublishesCreatedThenStarted()
    {
        var result = await _service.CreateAndStart(Request("https://a.example/"), default);

        result.IsSuccess.Should().BeTrue();
        _frontier.AddedSeeds.Should().ContainSingle();
        _events.Published.Select(e => e.EventType).Should().Equal(CrawlEventTypes.JobCreated, CrawlEventTypes.JobStarted);
    }

    [Fact]
    public async Task CreateAndStartWithUnsafeSeedStartsNothing()
    {
        var result = await _service.CreateAndStart(Request("http://10.0.0.1/"), default);

        result.IsFailed.Should().BeTrue();
        _frontier.AddedSeeds.Should().BeEmpty();
    }

    [Fact]
    public async Task ActionsOnAMissingJobFailWithAJobNotFoundError()
    {
        (await _service.Start(99, default)).HasError<JobNotFoundError>().Should().BeTrue();
        (await _service.Pause(99, default)).HasError<JobNotFoundError>().Should().BeTrue();
        (await _service.Cancel(99, default)).HasError<JobNotFoundError>().Should().BeTrue();
    }

    [Fact]
    public async Task AnInvalidTransitionIsNotAJobNotFoundError()
    {
        AddJob(CrawlJobStatus.Pending);

        var result = await _service.Pause(5, default);

        result.IsFailed.Should().BeTrue();
        result.HasError<JobNotFoundError>().Should().BeFalse();
    }

    [Fact]
    public async Task RecrawlOfACompletedJobQueuesItsLinksAndRunsItAgain()
    {
        var job = AddJob(CrawlJobStatus.Running);
        job.Complete(TestData.Now);
        _frontier.RequeueResult = 3;

        var result = await _service.Recrawl(5, RequeueScope.All, default);

        result.Value.Should().Be(3);
        job.Status.Should().Be(CrawlJobStatus.Running);
        job.CompletedAt.Should().BeNull();
        _frontier.Requeued.Should().ContainSingle().Which.Should().Be((5, RequeueScope.All));
        _jobs.Saved.Should().Contain(job);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobRecrawlRequested);
    }

    [Fact]
    public async Task RecrawlThatQueuesNothingFailsAndLeavesTheJobAsItWas()
    {
        var job = AddJob(CrawlJobStatus.Running);
        job.Complete(TestData.Now);
        _frontier.RequeueResult = 0;

        var result = await _service.Recrawl(5, RequeueScope.Failed, default);

        result.IsFailed.Should().BeTrue();
        result.Errors[0].Message.Should().Be("No link of this crawl has failed.");
        _jobs.Saved.Should().BeEmpty();
        _events.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task RecrawlOfOneLinkOfACancelledJobIsRefused()
    {
        var job = AddJob(CrawlJobStatus.Running);
        job.Cancel(TestData.Now);

        var result = await _service.Recrawl(5, RequeueScope.Link(9), default);

        result.IsFailed.Should().BeTrue();
        _frontier.Requeued.Should().BeEmpty();
    }

    [Fact]
    public async Task RecrawlOfAMissingJobFailsWithNotFound()
    {
        var result = await _service.Recrawl(404, RequeueScope.All, default);

        result.Errors.Should().ContainSingle().Which.Should().BeOfType<JobNotFoundError>();
    }

    [Fact]
    public async Task RecrawlThatQueuesNothingSaysWhatWasAskedFor()
    {
        AddJob(CrawlJobStatus.Running);
        _frontier.RequeueResult = 0;

        var one = await _service.Recrawl(5, RequeueScope.Link(9), default);
        var all = await _service.Recrawl(5, RequeueScope.All, default);

        one.Errors[0].Message.Should().Be("This link is not part of the crawl, or it is being fetched right now.");
        all.Errors[0].Message.Should().Be("This crawl has no links to fetch again.");
    }

    [Fact]
    public async Task PauseSavesTheJobAndPublishesTheEvent()
    {
        var job = AddJob(CrawlJobStatus.Running);

        (await _service.Pause(5, default)).IsSuccess.Should().BeTrue();

        _jobs.Saved.Should().Contain(job);
        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobPaused);
    }

    [Fact]
    public async Task RecrawlOfAFailedLinkPublishesWhatWasQueued()
    {
        AddJob(CrawlJobStatus.Running);
        _frontier.RequeueResult = 4;

        await _service.Recrawl(5, RequeueScope.Failed, default);

        _events.Published.Should().ContainSingle(e => e.EventType == CrawlEventTypes.JobRecrawlRequested);
    }
}
