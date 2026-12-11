using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Crawling;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Crawling;

public class CrawlUrlHandlerTests
{
    private readonly FakeTimeProvider _time = new(TestData.Now);
    private readonly FakeUrlFrontier _frontier = new();

    private CrawlUrlHandler Handler(FakeFetcher fetcher, string robots = TestCrawling.OpenRobots) =>
        TestCrawling.Handler(_time, _frontier, fetcher, TestCrawling.Gate(_time, robots));

    private static FetchResponse Html(string html, int status = 200) =>
        new() { StatusCode = status, ContentType = "text/html", Content = System.Text.Encoding.UTF8.GetBytes(html) };

    [Fact]
    public async Task HandleWhenRobotsBlockDisablesUrlAndDoesNotFetch()
    {
        var fetcher = new FakeFetcher();

        await Handler(fetcher, "User-agent: *\nDisallow: /\n").Handle(TestData.Url(), default);

        fetcher.Fetched.Should().BeEmpty();
        var completed = _frontier.Completed.Should().ContainSingle().Subject;
        completed.Update.Should().Be(new UrlUpdate(UrlStatus.Disabled, null, 0, "robots", null));
        completed.Page.Should().BeNull();
    }

    [Fact]
    public async Task HandleOfARobotsBlockLeavesTheHostPacingAlone()
    {
        await Handler(new FakeFetcher(), "User-agent: *\nDisallow: /\n").Handle(TestData.Url(), default);

        _frontier.Completed.Single().Update.Pacing.Should().BeNull();
    }

    [Fact]
    public async Task HandleHtmlSuccessStoresMarkdownAndMarksTheUrlDone()
    {
        var response = Html("<html><head><title>Hi</title></head><body><h1>Hello</h1><p>World</p></body></html>");

        await Handler(new FakeFetcher(response)).Handle(TestData.Url(), default);

        var completed = _frontier.Completed.Should().ContainSingle().Subject;
        completed.Update.Should().Be(new UrlUpdate(UrlStatus.Done, null, 0, null, null, new HostPacingUpdate(TimeSpan.FromSeconds(1), 0, 0)));
        var content = completed.Page!.Content!;
        content.Title.Should().Be("Hi");
        content.Markdown.Should().Contain("# Hello").And.Contain("World");
        content.ContentHash.Should().HaveLength(64);
        content.StatusCode.Should().Be(200);
    }

    [Fact]
    public async Task HandleQueuesTheLinksOfThePage()
    {
        var url = TestData.Url() with { Settings = new CrawlSettings { MaxDepth = 2 } };
        var response = Html("<html><body><a href=\"/next\">next</a></body></html>");

        await Handler(new FakeFetcher(response)).Handle(url, default);

        _frontier.Completed.Single().Page!.Links.Select(link => link.NormalizedUrl).Should().Equal("https://a.example/next");
    }

    [Fact]
    public async Task HandleServerErrorSchedulesRetryWithoutAPage()
    {
        await Handler(new FakeFetcher(TestData.Response(500))).Handle(TestData.Url(failCount: 1), default);

        var completed = _frontier.Completed.Single();
        completed.Page.Should().BeNull();
        completed.Update.Should().Be(new UrlUpdate(UrlStatus.Idle, TestData.Now.AddMinutes(2), 2, "http-500", null, new HostPacingUpdate(TimeSpan.FromSeconds(2), null, 1)));
    }

    [Fact]
    public async Task HandleAdaptsTheHostDelayToSlowResponses()
    {
        var url = TestData.Url() with { CrawlDelayMs = 1000, AvgResponseMs = 4000, ConsecutiveFailures = 0 };

        await Handler(new FakeFetcher(TestData.Response(200) with { ResponseTimeMs = 4000 })).Handle(url, default);

        _frontier.Completed.Single().Update.Pacing.Should().Be(new HostPacingUpdate(TimeSpan.FromSeconds(20), 4000, 0));
    }

    [Fact]
    public async Task HandleSkipsContentThatIsNotText()
    {
        var pdf = new FetchResponse { StatusCode = 200, ContentType = "application/pdf", Content = "%PDF-1.4 binary"u8.ToArray() };

        await Handler(new FakeFetcher(pdf)).Handle(TestData.Url(), default);

        var page = _frontier.Completed.Single().Page!;
        page.Content.Should().BeNull();
        page.SkipReason.Should().Be(PageProcessor.NotText);
    }

    [Fact]
    public async Task HandleKeepsMarkdownAsItIs()
    {
        var markdown = new FetchResponse { StatusCode = 200, ContentType = "text/markdown; charset=utf-8", Content = "# Docs\n\nText\n"u8.ToArray() };

        await Handler(new FakeFetcher(markdown)).Handle(TestData.Url(), default);

        _frontier.Completed.Single().Page!.Content!.Markdown.Should().Be("# Docs\n\nText");
    }

    [Fact]
    public async Task HandleHtmlErrorPageIsDisabledWithoutContent()
    {
        await Handler(new FakeFetcher(Html("<html>missing</html>", 404))).Handle(TestData.Url(), default);

        var completed = _frontier.Completed.Single();
        completed.Page.Should().BeNull();
        completed.Update.FailReason.Should().Be("http-404");
    }

    [Fact]
    public async Task HandleRecordsThatTheBodyWasCutAtTheCap()
    {
        await Handler(new FakeFetcher(TestData.Response(200) with { BodyTruncated = true })).Handle(TestData.Url(), default);

        _frontier.Completed.Single().Page!.Content!.Truncated.Should().BeTrue();
    }

    [Fact]
    public async Task HandleEmptyBodyIsSkipped()
    {
        await Handler(new FakeFetcher(TestData.Response(200) with { Content = [] })).Handle(TestData.Url(), default);

        _frontier.Completed.Single().Page!.SkipReason.Should().Be(PageProcessor.Empty);
    }
}
