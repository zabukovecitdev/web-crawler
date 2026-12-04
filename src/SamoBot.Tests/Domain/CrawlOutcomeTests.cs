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
        update.NewUrl.Should().Be(new NewUrl(7, "https://a.example/new?b=2&a=1", "https://a.example/new?a=1&b=2", "a.example", 3, RedirectHops: 1));
    }

    [Fact]
    public void RedirectedToNonWebSchemeAddsNoNewUrl()
    {
        var update = new Redirected("ftp://a.example/file").ToUpdate(Url(), Now);

        update.NewUrl.Should().BeNull();
        update.FailReason.Should().Be(Redirected.Rejected);
    }

    [Theory]
    [InlineData(0, 5, true)]
    [InlineData(4, 5, true)]
    [InlineData(5, 5, false)]
    [InlineData(0, 0, false)]
    [InlineData(1, 2, true)]
    public void ARedirectIsFollowedOnlyWhileTheHopsAreUnderTheRedirectLimitOfTheSettings(int hops, int maxRedirects, bool followed)
    {
        var url = Url() with { RedirectHops = hops, Settings = new CrawlSettings { MaxRedirects = maxRedirects } };

        var update = new Redirected("https://a.example/next").ToUpdate(url, Now);

        (update.NewUrl is not null, update.FailReason).Should().Be((followed, followed ? Redirected.Reason : Redirected.Rejected));
    }

    [Fact]
    public void TheTargetOfARedirectCountsOneMoreHopAndKeepsTheSeedMark()
    {
        var url = SeedOn("a.example") with { RedirectHops = 2 };

        var update = new Redirected("https://www.a.example/").ToUpdate(url, Now);

        update.NewUrl.Should().Be(new NewUrl(7, "https://www.a.example/", "https://www.a.example/", "www.a.example", 0, RedirectHops: 3, IsSeed: true));
    }

    [Fact]
    public void TheTargetOfARedirectOfAUrlThatIsNotASeedIsNotASeed()
    {
        var update = new Redirected("https://www.a.example/").ToUpdate(SeedOn("a.example") with { IsSeed = false }, Now);

        update.NewUrl!.IsSeed.Should().BeFalse();
    }

    private static ClaimedUrl SeedOn(string host, RedirectScope scope = RedirectScope.WwwVariant) =>
        Url() with { Host = host, Url = $"https://{host}/", Depth = 0, IsSeed = true, Settings = new CrawlSettings { RedirectScope = scope } };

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

    [Theory]
    [InlineData(RedirectScope.WwwVariant)]
    [InlineData(RedirectScope.AnyHost)]
    public void ARedirectOfAUrlThatIsNotASeedNamesNoHostToAllowEvenAtDepthZero(RedirectScope scope)
    {
        var sitemapUrl = SeedOn("a.example", scope) with { IsSeed = false, Depth = 0 };

        var update = new Redirected("https://other.example/").ToUpdate(sitemapUrl, Now);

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
