using System.Text;
using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Crawling;

public class PageProcessorTests
{
    private readonly FakeTimeProvider _time = new(TestData.Now);

    private CrawledPage Process(string body, string? contentType = "text/html", ResponseHeaders? headers = null) =>
        TestCrawling.Processor(_time).Process(
            TestData.Url("https://a.example/x"),
            new FetchResponse
            {
                StatusCode = 200,
                ContentType = contentType,
                Content = Encoding.UTF8.GetBytes(body),
                ResponseHeaders = headers ?? ResponseHeaders.None
            });

    [Theory]
    [InlineData("<meta name=\"robots\" content=\"noarchive\">", PageProcessor.NoArchive)]
    [InlineData("<meta name=\"robots\" content=\"noindex\">", PageProcessor.NoIndex)]
    [InlineData("<link rel=\"canonical\" href=\"https://a.example/other\">", PageProcessor.CanonicalElsewhere)]
    public void ADirectiveThatForbidsKeepingThePageSkipsIt(string head, string reason)
    {
        var page = Process($"<html><head>{head}</head><body><p>Text</p></body></html>");

        page.Content.Should().BeNull();
        page.SkipReason.Should().Be(reason);
    }

    [Fact]
    public void ANoindexHeaderSkipsThePage()
    {
        var page = Process("<html><body>x</body></html>", headers: TestDirectives.Header("X-Robots-Tag", "noindex"));

        page.SkipReason.Should().Be(PageProcessor.NoIndex);
    }

    [Fact]
    public void APageWhoseUnavailableAfterDateHasPassedIsSkipped()
    {
        var page = Process("<html><head><meta name=\"robots\" content=\"unavailable_after: 2025-01-01\"></head><body>x</body></html>");

        page.SkipReason.Should().Be(PageProcessor.NoIndex);
    }

    [Fact]
    public void ACanonicalThatPointsAtThePageItselfKeepsIt()
    {
        var page = Process("<html><head><link rel=\"canonical\" href=\"https://a.example/x\"><title>T</title><meta name=\"description\" content=\"D\"></head><body lang=\"en\">x</body></html>");

        page.SkipReason.Should().BeNull();
        page.Content!.CanonicalUrl.Should().Be("https://a.example/x");
        (page.Content.Title, page.Content.Description).Should().Be(("T", "D"));
    }

    [Fact]
    public void ANoindexPageStillGivesItsLinks()
    {
        var page = Process("<html><head><meta name=\"robots\" content=\"noindex\"></head><body><a href=\"/y\">y</a></body></html>");

        page.Links.Select(link => link.NormalizedUrl).Should().Equal("https://a.example/y");
    }

    [Fact]
    public void ANofollowPageGivesNoLinks()
    {
        var page = Process("<html><head><meta name=\"robots\" content=\"nofollow\"></head><body><a href=\"/y\">y</a></body></html>");

        page.Links.Should().BeEmpty();
        page.Content.Should().NotBeNull();
    }

    [Fact]
    public void PlainTextIsKeptAsItIsWithoutTheOuterWhitespace()
    {
        var page = Process("  line one\nline two\n\n", "text/plain");

        page.Content!.Markdown.Should().Be("line one\nline two");
    }

    [Fact]
    public void HtmlSentAsPlainTextIsConvertedToMarkdown()
    {
        var page = Process("<!doctype html><html><body><h2>Title</h2></body></html>", "text/plain");

        page.Content!.Markdown.Should().Contain("## Title");
    }

    [Fact]
    public void TheHashIsTheSha256OfTheMarkdown()
    {
        var page = Process("# Doc", "text/markdown");

        page.Content!.ContentHash.Should().Be(Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData("# Doc"u8)));
        page.Content.NormalizedUrl.Should().Be("https://a.example/x");
    }

    [Fact]
    public void AnHtmlPageUsesTheConverter()
    {
        var processor = TestCrawling.Processor(_time, new FakeMarkdownConverter("converted"));
        var response = new FetchResponse { StatusCode = 200, ContentType = "text/html", Content = "<html><body>x</body></html>"u8.ToArray() };

        processor.Process(TestData.Url(), response).Content!.Markdown.Should().Be("converted");
    }
}
