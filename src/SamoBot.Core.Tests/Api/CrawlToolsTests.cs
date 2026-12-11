using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Tests.Fakes;

namespace SamoBot.Core.Tests.Api;

public class CrawlToolsTests
{
    private static async Task<JsonElement> Rpc(CrawlApiHost host, string method, object parameters)
    {
        var body = JsonSerializer.Serialize(new { jsonrpc = "2.0", id = 1, method, @params = parameters });
        using var request = new HttpRequestMessage(HttpMethod.Post, "/mcp") { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        var response = await host.Client.SendAsync(request);
        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var text = await response.Content.ReadAsStringAsync();
        var data = text.Split('\n').FirstOrDefault(line => line.StartsWith("data:", StringComparison.Ordinal));
        return JsonSerializer.Deserialize<JsonElement>(data is null ? text : data["data:".Length..]);
    }

    private static Task<JsonElement> Call(CrawlApiHost host, string tool, object arguments) =>
        Rpc(host, "tools/call", new { name = tool, arguments });

    private static JsonElement Structured(JsonElement response)
    {
        var result = response.GetProperty("result");
        return result.TryGetProperty("structuredContent", out var structured)
            ? structured
            : JsonSerializer.Deserialize<JsonElement>(result.GetProperty("content")[0].GetProperty("text").GetString()!);
    }

    [Fact]
    public async Task TheServerListsTheThreeCrawlTools()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await Rpc(host, "tools/list", new { });

        var names = response.GetProperty("result").GetProperty("tools").EnumerateArray().Select(tool => tool.GetProperty("name").GetString());
        names.Should().BeEquivalentTo("start_crawl", "get_crawl_status", "get_crawl_content");
    }

    [Fact]
    public async Task StartCrawlReturnsTheCrawlAndIsIdempotent()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var arguments = new { conversationId = "conv-1", url = "https://a.example/" };

        var first = Structured(await Call(host, "start_crawl", arguments));
        var again = Structured(await Call(host, "start_crawl", arguments));

        first.GetProperty("status").GetString().Should().Be("running");
        again.GetProperty("id").GetGuid().Should().Be(first.GetProperty("id").GetGuid());
        host.Jobs.All.Should().ContainSingle();
    }

    [Fact]
    public async Task StartCrawlWithABadUrlIsAToolError()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await Call(host, "start_crawl", new { conversationId = "conv-1", url = "http://localhost/" });

        var result = response.GetProperty("result");
        result.GetProperty("isError").GetBoolean().Should().BeTrue();
        result.GetProperty("content")[0].GetProperty("text").GetString().Should().Contain("url:");
    }

    [Fact]
    public async Task StartCrawlWithOtherOptionsNamesTheExistingCrawl()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var first = Structured(await Call(host, "start_crawl", new { conversationId = "conv-1", url = "https://a.example/" }));

        var response = await Call(host, "start_crawl", new { conversationId = "conv-1", url = "https://a.example/", scope = "site" });

        response.GetProperty("result").GetProperty("content")[0].GetProperty("text").GetString()
            .Should().Contain(first.GetProperty("id").GetString());
    }

    [Fact]
    public async Task StatusAndContentReadTheCrawl()
    {
        await using var host = await CrawlApiHost.StartAsync();
        var job = host.Jobs.Add(TestJobs.WithStatus(TestJobs.Page(), CrawlJobStatus.Completed));
        host.Results.Stored.AddRange(Enumerable.Range(1, 7).Select(i => FakeCrawlResults.Page(i, $"# Page {i}")));

        var status = Structured(await Call(host, "get_crawl_status", new { id = job.Token }));
        var content = Structured(await Call(host, "get_crawl_content", new { id = job.Token, maxChars = 4 }));

        status.GetProperty("done").GetBoolean().Should().BeTrue();
        var items = content.GetProperty("items").EnumerateArray().ToList();
        items.Should().HaveCount(5);
        items[0].GetProperty("markdown").GetString().Should().Be("# Pa");
        content.GetProperty("nextCursor").GetString().Should().NotBeNull();
    }

    [Fact]
    public async Task AnUnknownCrawlIsAToolError()
    {
        await using var host = await CrawlApiHost.StartAsync();

        var response = await Call(host, "get_crawl_status", new { id = Guid.NewGuid() });

        response.GetProperty("result").GetProperty("isError").GetBoolean().Should().BeTrue();
    }

    [Fact]
    public async Task TheMcpEndpointNeedsTheKey()
    {
        await using var host = await CrawlApiHost.StartAsync();
        host.Client.DefaultRequestHeaders.Remove("X-Api-Key");

        var response = await host.Client.PostAsync("/mcp", new StringContent("{}", Encoding.UTF8, "application/json"));

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }
}
