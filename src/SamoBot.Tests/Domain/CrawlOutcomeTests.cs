using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Tests.Domain;

public class CrawlOutcomeTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static ClaimedUrl Url(int failCount = 2) => new()
    {
        Id = 1,
        CrawlJobId = 7,
        Host = "a.example",
        Url = "https://a.example/x",
        NormalizedUrl = "https://a.example/x",
        Depth = 3,
        FailCount = failCount,
        UseJsRendering = false
    };

    [Fact]
    public void SucceededSetsIdleResetsFailCountAndSchedulesRecrawl()
    {
        var update = new Succeeded(TimeSpan.FromDays(1)).ToUpdate(Url(), Now);

        update.Should().Be(new UrlUpdate(UrlStatus.Idle, Now.AddDays(1), 0, null, null));
    }

    [Fact]
    public void RetryLaterIncrementsFailCountAndAppliesDelay()
    {
        var update = new RetryLater("http-500", TimeSpan.FromMinutes(4)).ToUpdate(Url(), Now);

        update.Should().Be(new UrlUpdate(UrlStatus.Idle, Now.AddMinutes(4), 3, "http-500", null));
    }

    [Fact]
    public void DisabledKeepsFailCountAndStoresReason()
    {
        var update = new Disabled("robots").ToUpdate(Url(), Now);

        update.Should().Be(new UrlUpdate(UrlStatus.Disabled, null, 2, "robots", null));
    }

    [Fact]
    public void RedirectedDisablesUrlAndAddsTargetAtSameDepth()
    {
        var update = new Redirected("/new?b=2&a=1").ToUpdate(Url(), Now);

        update.Status.Should().Be(UrlStatus.Disabled);
        update.FailReason.Should().Be("redirect");
        update.NewUrl.Should().Be(new NewUrl(7, "https://a.example/new?b=2&a=1", "https://a.example/new?a=1&b=2", "a.example", 3));
    }

    [Fact]
    public void RedirectedToNonWebSchemeAddsNoNewUrl()
    {
        var update = new Redirected("ftp://a.example/file").ToUpdate(Url(), Now);

        update.NewUrl.Should().BeNull();
    }

    private static ClaimedUrl SeedOn(string host, RedirectScope scope = RedirectScope.WwwVariant) =>
        Url() with { Host = host, Url = $"https://{host}/", Depth = 0, RedirectScope = scope };

    [Theory]
    [InlineData("example.com", "https://www.example.com/", "www.example.com")]
    [InlineData("www.example.com", "https://example.com/", "example.com")]
    public void ARedirectWithTheWwwVariantScopeToTheWwwVariantOfItsHostNamesTheHostToAllow(string host, string target, string expected)
    {
        var update = new Redirected(target).ToUpdate(SeedOn(host), Now);

        update.AllowedHost.Should().Be(expected);
    }

    [Theory]
    [InlineData("example.com", "https://other.example/")]
    [InlineData("example.com", "https://www.other.example/")]
    [InlineData("example.com", "https://example.com/en")]
    public void ARedirectWithTheWwwVariantScopeAnywhereElseNamesNoHostToAllow(string host, string target)
    {
        var update = new Redirected(target).ToUpdate(SeedOn(host), Now);

        update.AllowedHost.Should().BeNull();
    }

    [Fact]
    public void ARedirectOfADeeperUrlToTheWwwVariantNamesNoHostToAllow()
    {
        var update = new Redirected("https://www.a.example/").ToUpdate(SeedOn("a.example") with { Depth = 1 }, Now);

        update.AllowedHost.Should().BeNull();
    }

    [Fact]
    public void ARedirectWithTheAnyHostScopeNamesTheHostItGoesToWhateverItIs()
    {
        var update = new Redirected("https://other.example/").ToUpdate(SeedOn("example.com", RedirectScope.AnyHost), Now);

        update.AllowedHost.Should().Be("other.example");
    }

    [Fact]
    public void ARedirectWithTheSameHostScopeNamesNoHostToAllow()
    {
        var update = new Redirected("https://www.example.com/").ToUpdate(SeedOn("example.com", RedirectScope.SameHost), Now);

        update.AllowedHost.Should().BeNull();
    }
}
