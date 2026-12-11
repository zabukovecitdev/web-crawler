using System.Text.Json.Serialization;

namespace SamoBot.Core.Domain;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum SitemapKind
{
    Index,
    UrlSet
}

public sealed record SitemapEntry(string Loc, string NormalizedLoc, DateTimeOffset? LastModified);

public sealed record SitemapDownload(int StatusCode, byte[]? Content)
{
    public bool IsSuccess => StatusCode is >= 200 and <= 299 && Content is { Length: > 0 };
}
