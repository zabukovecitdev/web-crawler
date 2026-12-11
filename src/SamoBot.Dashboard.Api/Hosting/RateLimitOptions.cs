using System.Globalization;

namespace SamoBot.Dashboard.Api.Hosting;

public sealed class RateLimitOptions
{
    public const string SectionName = "RateLimiting";

    public int UserPermitsPerMinute { get; init; } = 300;

    public int AnonymousPermitsPerMinute { get; init; } = 120;

    public int SignInPermitsPerMinute { get; init; } = 10;

    public static RateLimitOptions From(IConfigurationSection section)
    {
        var defaults = new RateLimitOptions();
        var limits = new RateLimitOptions
        {
            UserPermitsPerMinute = Read(section, nameof(UserPermitsPerMinute)) ?? defaults.UserPermitsPerMinute,
            AnonymousPermitsPerMinute = Read(section, nameof(AnonymousPermitsPerMinute)) ?? defaults.AnonymousPermitsPerMinute,
            SignInPermitsPerMinute = Read(section, nameof(SignInPermitsPerMinute)) ?? defaults.SignInPermitsPerMinute
        };
        Require(limits.UserPermitsPerMinute, nameof(UserPermitsPerMinute));
        Require(limits.AnonymousPermitsPerMinute, nameof(AnonymousPermitsPerMinute));
        Require(limits.SignInPermitsPerMinute, nameof(SignInPermitsPerMinute));
        return limits;
    }

    private static int? Read(IConfigurationSection section, string key)
    {
        var text = section[key];
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }

        return int.TryParse(text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : throw new InvalidOperationException($"{SectionName}:{key} must be a whole number.");
    }

    private static void Require(int value, string name)
    {
        if (value < 1)
        {
            throw new InvalidOperationException($"{SectionName}:{name} must be at least 1.");
        }
    }
}
