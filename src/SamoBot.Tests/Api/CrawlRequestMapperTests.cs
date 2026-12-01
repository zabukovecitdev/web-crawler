using FluentAssertions;
using SamoBot.Api.Contracts;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Api;

public class CrawlRequestMapperTests
{
    private static CreateCrawlRequest Request(string mode, int? linkLimit = null, int? maxDepth = null) =>
        new() { Mode = mode, Url = "https://a.example/", LinkLimit = linkLimit, MaxDepth = maxDepth };

    private static string Field(FluentResults.IError error) => (string)error.Metadata[CrawlRequestMapper.FieldKey];

    [Fact]
    public void APageRequestBecomesAPageJob()
    {
        var job = CrawlRequestMapper.ToNewJob(Request("page"), "u1", 50_000).Value;

        (job.OwnerUserId, job.Mode, job.MaxUrls, job.MaxDepth).Should().Be(("u1", CrawlMode.Page, (int?)null, (int?)null));
        job.SeedUrls.Should().Equal("https://a.example/");
    }

    [Fact]
    public void ASiteRequestGetsTheServerCap()
    {
        var job = CrawlRequestMapper.ToNewJob(Request("SITE"), null, 1234).Value;

        (job.Mode, job.MaxUrls, job.MaxDepth).Should().Be((CrawlMode.Site, 1234, (int?)null));
    }

    [Fact]
    public void ASpiderRequestWithoutLimitsGetsTheDefaults()
    {
        var job = CrawlRequestMapper.ToNewJob(Request("spider"), null, 1).Value;

        (job.Mode, job.MaxUrls, job.MaxDepth).Should().Be((CrawlMode.Spider, 500, 3));
    }

    [Fact]
    public void ASpiderRequestKeepsItsLimits()
    {
        var job = CrawlRequestMapper.ToNewJob(Request("spider", 10_000, 10), null, 1).Value;

        (job.MaxUrls, job.MaxDepth).Should().Be((10_000, 10));
    }

    [Theory]
    [InlineData("")]
    [InlineData("crawl")]
    [InlineData("1")]
    public void AnUnknownModeIsRejected(string mode)
    {
        var result = CrawlRequestMapper.ToNewJob(Request(mode), null, 1);

        result.Errors.Select(Field).Should().Equal("mode");
    }

    [Theory]
    [InlineData(0, 3, "linkLimit")]
    [InlineData(10_001, 3, "linkLimit")]
    [InlineData(500, 0, "maxDepth")]
    [InlineData(500, 11, "maxDepth")]
    public void ASpiderLimitOutsideItsRangeIsRejected(int linkLimit, int maxDepth, string field)
    {
        var result = CrawlRequestMapper.ToNewJob(Request("spider", linkLimit, maxDepth), null, 1);

        result.Errors.Select(Field).Should().Equal(field);
    }

    [Theory]
    [InlineData("page")]
    [InlineData("site")]
    public void ALimitIsRejectedOutsideTheSpiderMode(string mode)
    {
        var result = CrawlRequestMapper.ToNewJob(Request(mode, 5, 2), null, 1);

        result.Errors.Select(Field).Should().BeEquivalentTo("linkLimit", "maxDepth");
    }
}
