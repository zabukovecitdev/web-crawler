using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;

namespace SamoBot.Core.Jobs;

public static partial class CrawlRequestValidator
{
    public const int MaxConversationIdLength = 128;
    private const char Separator = '\n';

    public static (CrawlRequestSpec? Spec, IReadOnlyDictionary<string, string> Errors) Validate(CrawlRequest request, CrawlLimits limits)
    {
        var errors = new Dictionary<string, string>(StringComparer.Ordinal);
        var conversation = CheckConversation(request.ConversationId, errors);
        var url = CheckUrl(request.Url, errors);
        var scope = CrawlScopes.Parse(request.Scope);
        if (scope is null)
        {
            errors["scope"] = "Use page or site.";
        }

        var site = scope == CrawlScope.Site;
        var maxPages = site ? Range(request.MaxPages ?? limits.DefaultSitePages, 1, limits.MaxPagesPerJob, "maxPages", errors) : 1;
        var maxDepth = site ? Range(request.MaxDepth ?? limits.DefaultSiteDepth, 0, limits.MaxDepth, "maxDepth", errors) : 0;
        if (errors.Count > 0)
        {
            return (null, errors);
        }

        return (Spec(conversation!, url!, scope!.Value, maxPages, maxDepth), errors);
    }

    public static string KeyOf(string conversationId, string normalizedUrl) => Hash($"{conversationId}{Separator}{normalizedUrl}");

    private static CrawlRequestSpec Spec(string conversation, string url, CrawlScope scope, int maxPages, int maxDepth)
    {
        var requestHash = Hash(string.Join(Separator, url, scope.Name(), maxPages, maxDepth));
        return new CrawlRequestSpec(conversation, url, scope, maxPages, maxDepth, KeyOf(conversation, url), requestHash);
    }

    private static string? CheckConversation(string? value, Dictionary<string, string> errors)
    {
        if (string.IsNullOrEmpty(value) || value.Length > MaxConversationIdLength || !ConversationPattern().IsMatch(value))
        {
            errors["conversationId"] = $"Send a conversation id of 1 to {MaxConversationIdLength} characters (letters, digits, '.', '_', ':' or '-'), such as a UUID.";
            return null;
        }

        return value;
    }

    private static string? CheckUrl(string? value, Dictionary<string, string> errors)
    {
        var problem = SeedUrlValidator.Problem(value);
        if (problem is not null)
        {
            errors["url"] = char.ToUpperInvariant(problem[0]) + problem[1..];
            return null;
        }

        if (!UrlNormalizer.TryClean(value!.Trim(), out var clean) || clean is null)
        {
            errors["url"] = "The URL could not be normalized.";
            return null;
        }

        return clean.AbsoluteUri;
    }

    private static int Range(int value, int min, int max, string field, Dictionary<string, string> errors)
    {
        if (value < min || value > max)
        {
            errors[field] = $"Use a value from {min} to {max}.";
        }

        return value;
    }

    private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    [GeneratedRegex("^[A-Za-z0-9._:-]+$")]
    private static partial Regex ConversationPattern();
}
