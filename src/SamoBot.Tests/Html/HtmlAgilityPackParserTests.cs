using System.Text;
using FluentAssertions;
using SamoBot.Adapters.Html;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Html;

public class HtmlAgilityPackParserTests
{
    private const string Page = """
        <!DOCTYPE html>
        <html lang="en">
        <head>
          <title> Hello &amp; welcome </title>
          <meta name="description" content="A page">
          <meta name="keywords" content="a, b">
          <meta name="author" content="Ann">
          <meta name="robots" content="noindex, nofollow">
          <meta NAME="SamoBot" content="noarchive">
          <meta http-equiv="refresh" content="5; url=/next">
          <base href="/docs/">
          <link rel="canonical" href="https://a.example/canonical">
          <meta property="og:title" content="OG title">
          <meta name="twitter:card" content="summary">
          <script type="application/ld+json">{"@type":"Thing"}</script>
          <style>body { color: red; }</style>
        </head>
        <body>
          <h1>Main   heading</h1>
          <h2>Sub</h2>
          <p>Some   text <script>var hidden = 1;</script>here.</p>
          <a href="/about" rel="nofollow" title="About us">About  us</a>
          <a href="">empty</a>
          <img src="/logo.png" alt="Logo" width="10" height="20">
          <img alt="no source">
        </body>
        </html>
        """;

    private static ParsedPage Parse(string body, string? contentType = "text/html") =>
        new HtmlAgilityPackParser().Parse(new MemoryStream(Encoding.UTF8.GetBytes(body)), contentType);

    private const string MarkdownPage = """
        ---
        title: "Docs & guides"
        summary: Find guides.
        related:
          - /docs/other
        ---

        # Welcome

        Some **bold** text and a [link](/docs/next "Next page").

        ## Install

        ```bash
        npm i
        ```
        """;

    [Fact]
    public void ParseOfMarkdownTakesTitleAndDescriptionFromTheFrontMatter()
    {
        var page = Parse(MarkdownPage, "text/markdown; charset=utf-8");

        page.Title.Should().Be("Docs & guides");
        page.Description.Should().Be("Find guides.");
    }

    [Fact]
    public void ParseOfMarkdownExtractsHeadingsTextAndLinks()
    {
        var page = Parse(MarkdownPage, "text/markdown");

        page.Headings.Should().Equal(new ParsedHeading(1, "Welcome"), new ParsedHeading(2, "Install"));
        page.BodyText.Should().Contain("Some bold text and a link").And.NotContain("title:").And.NotContain("/docs/other");
        page.Links.Should().ContainSingle(l => l.Url == "/docs/next" && l.LinkText == "link");
    }

    [Fact]
    public void ParseOfMarkdownWithoutFrontMatterTakesTheTitleFromTheFirstLevelOneHeading()
    {
        Parse("Intro\n\n# The *real* title\n\n# Second", "text/x-markdown").Title.Should().Be("The real title");
    }

    [Fact]
    public void ParseExtractsMetadata()
    {
        var page = Parse(Page);

        page.Title.Should().Be("Hello & welcome");
        page.Description.Should().Be("A page");
        page.Keywords.Should().Be("a, b");
        page.Author.Should().Be("Ann");
        page.Language.Should().Be("en");
        page.Canonical.Should().Be("https://a.example/canonical");
    }

    [Fact]
    public void ParseExtractsTextWithoutScriptsAndStyles()
    {
        var page = Parse(Page);

        page.Headings.Should().Equal(new ParsedHeading(1, "Main heading"), new ParsedHeading(2, "Sub"));
        page.BodyText.Should().Contain("Some text here.").And.NotContain("hidden").And.NotContain("color: red");
    }

    [Fact]
    public void ParseExtractsLinksAndImagesAndSkipsEntriesWithoutTarget()
    {
        var page = Parse(Page);

        page.Links.Should().ContainSingle().Which.Should().BeEquivalentTo(
            new ParsedLink { Url = "/about", LinkText = "About us", Rel = "nofollow", Title = "About us" });
        page.Images.Should().ContainSingle().Which.Should().BeEquivalentTo(
            new ParsedImage { Src = "/logo.png", Alt = "Logo", Width = "10", Height = "20" });
    }

    [Fact]
    public void ParseExtractsRobotsAndStructuredData()
    {
        var page = Parse(Page);

        page.MetaTags.Should().Contain(new MetaTag("robots", "noindex, nofollow"))
            .And.Contain(new MetaTag("SamoBot", "noarchive"))
            .And.Contain(new MetaTag("refresh", "5; url=/next", HttpEquiv: true))
            .And.Contain(new MetaTag("description", "A page"));
        page.BaseHref.Should().Be("/docs/");
        page.OpenGraphData.Should().Contain("og:title", "OG title");
        page.TwitterCardData.Should().Contain("twitter:card", "summary");
        page.JsonLdData.Should().Equal("""{"@type":"Thing"}""");
    }

    [Theory]
    [InlineData("""<link rel="Canonical" href="/a">""")]
    [InlineData("""<link rel="alternate canonical" href="/a">""")]
    [InlineData("""<link href="/a" rel="canonical"><link rel="canonical" href="/b">""")]
    public void ParseFindsTheCanonicalLinkWhateverTheCaseOrOtherRelValues(string head) =>
        Parse($"<html><head>{head}</head></html>").Canonical.Should().Be("/a");

    [Fact]
    public void ParseOfAnEmptyDocumentReturnsEmptyValues()
    {
        var page = Parse(string.Empty);

        page.Title.Should().BeEmpty();
        page.Links.Should().BeEmpty();
        page.BodyText.Should().BeEmpty();
        page.MetaTags.Should().BeEmpty();
        page.BaseHref.Should().BeEmpty();
    }

    [Fact]
    public void ParseOfPlainTextKeepsTheTextAsBodyText()
    {
        var page = Parse("User-agent notes\n<not a tag> & more", "text/plain; charset=utf-8");

        page.BodyText.Should().Be("User-agent notes <not a tag> & more");
        page.Title.Should().BeEmpty();
        page.Links.Should().BeEmpty();
    }

    [Fact]
    public void ParseOfPlainTextThatStartsLikeHtmlParsesItAsHtml()
    {
        var page = Parse("<!doctype html><html><head><title>Wrong type</title></head><body><a href=\"/x\">x</a></body></html>", "text/plain");

        page.Title.Should().Be("Wrong type");
        page.Links.Should().ContainSingle(l => l.Url == "/x");
    }

    [Fact]
    public void ParseOfPlainTextFindsTheMarkdownLinksOfAnLlmsTxtFile()
    {
        const string llmsTxt = """
            # Docs

            > The documentation index.

            ## Documentation sets
            - [API guides](https://a.example/api/llms.txt): Quickstart and reference
            - [Blog](/blog/llms.txt)
            - ![Logo](/logo.png)

            See https://a.example/changelog for news, or write to team@a.example.
            """;

        var page = Parse(llmsTxt, "text/plain; charset=utf-8");

        page.Links.Select(l => l.Url).Should().Equal("https://a.example/api/llms.txt", "/blog/llms.txt", "https://a.example/changelog");
        page.Links[0].LinkText.Should().Be("API guides");
        page.BodyText.Should().Contain("Documentation sets");
    }
}
