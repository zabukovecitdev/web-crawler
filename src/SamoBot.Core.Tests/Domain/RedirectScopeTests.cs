using FluentAssertions;
using SamoBot.Core.Domain;

namespace SamoBot.Core.Tests.Domain;

public class RedirectScopeTests
{
    [Theory]
    [InlineData(RedirectScope.SameHost, "a.example", "a.example", true)]
    [InlineData(RedirectScope.SameHost, "a.example", "A.Example", true)]
    [InlineData(RedirectScope.SameHost, "a.example", "www.a.example", false)]
    [InlineData(RedirectScope.SameHost, "a.example", "b.example", false)]
    [InlineData(RedirectScope.WwwVariant, "a.example", "www.a.example", true)]
    [InlineData(RedirectScope.WwwVariant, "www.a.example", "a.example", true)]
    [InlineData(RedirectScope.WwwVariant, "a.example", "a.example", true)]
    [InlineData(RedirectScope.WwwVariant, "a.example", "www.b.example", false)]
    [InlineData(RedirectScope.WwwVariant, "a.example", "blog.a.example", false)]
    [InlineData(RedirectScope.AnyHost, "a.example", "b.example", true)]
    [InlineData(RedirectScope.AnyHost, "a.example", "a.example", true)]
    public void AllowsSaysWhereARedirectMayLead(RedirectScope scope, string host, string target, bool allowed) =>
        scope.Allows(host, target).Should().Be(allowed);
}
