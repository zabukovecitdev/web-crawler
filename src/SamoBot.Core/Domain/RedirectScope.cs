using System.Text.Json.Serialization;

namespace SamoBot.Core.Domain;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum RedirectScope
{
    SameHost,
    WwwVariant,
    AnyHost
}

public static class RedirectScopeExtensions
{
    private const string WwwPrefix = "www.";

    public static bool Allows(this RedirectScope scope, string host, string target) => scope switch
    {
        RedirectScope.AnyHost => true,
        RedirectScope.WwwVariant => string.Equals(WithoutWww(host), WithoutWww(target), StringComparison.OrdinalIgnoreCase),
        _ => string.Equals(host, target, StringComparison.OrdinalIgnoreCase)
    };

    private static string WithoutWww(string host) =>
        host.StartsWith(WwwPrefix, StringComparison.OrdinalIgnoreCase) ? host[WwwPrefix.Length..] : host;
}
