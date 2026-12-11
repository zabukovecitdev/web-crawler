using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Domain;

public class CrawlJobTests
{
    [Fact]
    public void APageJobStartsRunningAndExpiresAfterTheRetention()
    {
        var job = TestJobs.Page("https://a.example/x");

        job.Status.Should().Be(CrawlJobStatus.Running);
        job.StartedAt.Should().Be(TestData.Now);
        job.ExpiresAt.Should().Be(TestData.Now.AddDays(7));
        job.AllowedHosts.Should().Equal("a.example");
        (job.Owner, job.ConversationId, job.Scope).Should().Be(("owner", "conv-1", CrawlScope.Page));
        job.Token.Version.Should().Be(7);
    }

    [Fact]
    public void ASiteJobStartsSeeding()
    {
        var job = TestJobs.Site();

        job.Status.Should().Be(CrawlJobStatus.Seeding);
        job.StartedAt.Should().BeNull();
    }

    [Fact]
    public void TheSeedIsTheUrlOfTheJobAtDepthZero()
    {
        var job = TestJobs.Page("https://a.example:8080/x");

        job.Seed().Should().Be(new NewUrl(0, "https://a.example:8080/x", "https://a.example:8080/x", "a.example:8080", 0, IsSeed: true));
    }

    [Fact]
    public void CancelStopsAnActiveJobOnce()
    {
        var job = TestJobs.Page();
        var later = TestData.Now.AddMinutes(1);

        job.Cancel(later).Should().BeTrue();
        job.Cancel(later.AddMinutes(1)).Should().BeFalse();

        (job.Status, job.CompletedAt, job.UpdatedAt).Should().Be((CrawlJobStatus.Cancelled, later, later));
    }

    [Theory]
    [InlineData(CrawlJobStatus.Seeding, false)]
    [InlineData(CrawlJobStatus.Running, false)]
    [InlineData(CrawlJobStatus.Completed, true)]
    [InlineData(CrawlJobStatus.Failed, true)]
    [InlineData(CrawlJobStatus.Cancelled, true)]
    public void AStatusIsDoneOrActive(CrawlJobStatus status, bool done)
    {
        status.IsDone().Should().Be(done);
        status.IsActive().Should().Be(!done);
    }

    [Fact]
    public void AStatusIsWrittenInLowerCase() => CrawlJobStatus.Running.Word().Should().Be("running");

    [Theory]
    [InlineData(null, CrawlScope.Page)]
    [InlineData("", CrawlScope.Page)]
    [InlineData(" Page ", CrawlScope.Page)]
    [InlineData("SITE", CrawlScope.Site)]
    [InlineData("web", null)]
    public void AScopeIsParsedWithoutCase(string? name, CrawlScope? expected) => CrawlScopes.Parse(name).Should().Be(expected);

    [Fact]
    public void AScopeHasALowerCaseName()
    {
        CrawlScope.Page.Name().Should().Be("page");
        CrawlScope.Site.Name().Should().Be("site");
    }

    [Fact]
    public void TheProgressCountsEveryExcludedUrl() =>
        new CrawlProgress { ExcludedBy = new Dictionary<string, int> { ["robots"] = 2, ["noindex"] = 3 } }.Excluded.Should().Be(5);

    [Fact]
    public void APageWithoutContentKeepsItsStatusAndReason() =>
        CrawledPage.Without(204, "empty").Should().BeEquivalentTo(new CrawledPage(204, null, "empty", []));
}
