using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Jobs;

public class CrawlFailuresTests
{
    private static string? Describe(string? reason, int? status = null) =>
        CrawlFailures.Describe(
            TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Failed),
            new CrawlProgress { LastReason = reason, LastStatusCode = status });

    [Theory]
    [InlineData("robots", "robots.txt")]
    [InlineData("blocked-address", "private or reserved")]
    [InlineData("redirect-rejected", "redirects")]
    [InlineData("max-failures", "several attempts")]
    [InlineData("noindex", "noindex")]
    [InlineData("noarchive", "noarchive")]
    [InlineData("canonical-elsewhere", "canonical")]
    [InlineData("not-text", "not HTML")]
    [InlineData("empty", "empty body")]
    [InlineData("http-404", "HTTP 404")]
    public void AFailedJobSaysWhy(string reason, string expected) => Describe(reason).Should().Contain(expected);

    [Fact]
    public void AFailureWithAStatusCodeNamesIt() => Describe("other", 503).Should().Be("The server answered HTTP 503.");

    [Fact]
    public void AFailureWithoutAReasonSaysNoContentWasFetched() => Describe(null).Should().Be("No content could be fetched for this URL.");

    [Fact]
    public void AJobThatDidNotFailHasNoError() =>
        CrawlFailures.Describe(TestJobs.Page(), new CrawlProgress { LastReason = "robots" }).Should().BeNull();
}
