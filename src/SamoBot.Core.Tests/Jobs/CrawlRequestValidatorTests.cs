using FluentAssertions;
using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Tests.Jobs;

public class CrawlRequestValidatorTests
{
    private static readonly CrawlLimits Limits = new() { MaxPagesPerJob = 50, DefaultSitePages = 20, MaxDepth = 4, DefaultSiteDepth = 2 };

    private static (CrawlRequestSpec? Spec, IReadOnlyDictionary<string, string> Errors) Validate(
        string? conversation = "conv-1", string? url = "https://a.example/", string? scope = null, int? maxPages = null, int? maxDepth = null) =>
        CrawlRequestValidator.Validate(new CrawlRequest(conversation, url, scope, maxPages, maxDepth), Limits);

    [Fact]
    public void APageRequestFetchesOnePageAtDepthZero()
    {
        var spec = Validate(maxPages: 40, maxDepth: 3).Spec!;

        (spec.Scope, spec.MaxPages, spec.MaxDepth).Should().Be((CrawlScope.Page, 1, 0));
        spec.Settings.Should().Be(new CrawlSettings { MaxDepth = 0, MaxUrls = 6, RedirectScope = RedirectScope.AnyHost });
    }

    [Fact]
    public void ASiteRequestTakesTheDefaultsAndSeedsFromTheSitemap()
    {
        var spec = Validate(scope: "Site").Spec!;

        (spec.Scope, spec.MaxPages, spec.MaxDepth).Should().Be((CrawlScope.Site, 20, 2));
        spec.Settings.Should().Be(new CrawlSettings { MaxDepth = 2, MaxUrls = 20, SeedFromSitemap = true, RedirectScope = RedirectScope.WwwVariant });
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(50, 4)]
    public void ASiteRequestAcceptsTheLimitsAtTheirEdges(int maxPages, int maxDepth)
    {
        var spec = Validate(scope: "site", maxPages: maxPages, maxDepth: maxDepth).Spec!;

        (spec.MaxPages, spec.MaxDepth).Should().Be((maxPages, maxDepth));
    }

    [Theory]
    [InlineData(0, 2, "maxPages")]
    [InlineData(51, 2, "maxPages")]
    [InlineData(10, -1, "maxDepth")]
    [InlineData(10, 5, "maxDepth")]
    public void ASiteRequestOutsideTheLimitsNamesTheField(int maxPages, int maxDepth, string field)
    {
        var (spec, errors) = Validate(scope: "site", maxPages: maxPages, maxDepth: maxDepth);

        spec.Should().BeNull();
        errors.Should().ContainSingle().Which.Key.Should().Be(field);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("has space")]
    [InlineData("a/b")]
    public void ABadConversationIdIsRejected(string? conversation) =>
        Validate(conversation: conversation).Errors.Should().ContainKey("conversationId");

    [Fact]
    public void AConversationIdHasALengthLimit()
    {
        Validate(conversation: new string('a', CrawlRequestValidator.MaxConversationIdLength)).Spec.Should().NotBeNull();
        Validate(conversation: new string('a', CrawlRequestValidator.MaxConversationIdLength + 1)).Errors.Should().ContainKey("conversationId");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("ftp://a.example/")]
    [InlineData("http://localhost/")]
    public void ABadUrlIsRejectedWithACapitalizedMessage(string? url)
    {
        var errors = Validate(url: url).Errors;

        char.IsUpper(errors["url"][0]).Should().BeTrue();
    }

    [Fact]
    public void AnUnknownScopeIsRejected() => Validate(scope: "web").Errors.Should().ContainKey("scope");

    [Fact]
    public void EveryProblemIsReportedAtOnce() =>
        Validate(conversation: null, url: null, scope: "web").Errors.Keys.Should().BeEquivalentTo("conversationId", "url", "scope");

    [Fact]
    public void TheUrlIsNormalizedBeforeItIsKeyed()
    {
        var spec = Validate(url: " HTTPS://A.Example/path?utm_source=x ").Spec!;

        spec.Url.Should().Be("https://a.example/path");
        spec.IdempotencyKey.Should().Be(CrawlRequestValidator.KeyOf("conv-1", "https://a.example/path"));
    }

    [Fact]
    public void TheKeyDependsOnTheConversationAndTheUrlOnly()
    {
        var page = Validate().Spec!;
        var site = Validate(scope: "site").Spec!;
        var other = Validate(conversation: "conv-2").Spec!;

        site.IdempotencyKey.Should().Be(page.IdempotencyKey);
        site.RequestHash.Should().NotBe(page.RequestHash);
        other.IdempotencyKey.Should().NotBe(page.IdempotencyKey);
        page.IdempotencyKey.Should().MatchRegex("^[0-9a-f]{64}$");
    }

    [Fact]
    public void TheKeyIsTheSha256OfTheConversationAndUrl() =>
        CrawlRequestValidator.KeyOf("c", "u").Should().Be(Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData("c\nu"u8)));
}
