namespace SamoBot.Core.Domain;

public static class OverridableSettings
{
    public const string MaxDepth = "maxDepth";
    public const string LinkLimit = "linkLimit";
    public const string FollowExternalLinks = "followExternalLinks";

    public static readonly IReadOnlyList<string> All = [MaxDepth, LinkLimit, FollowExternalLinks];

    public static HashSet<string> Set(params string[] names) => new(names, StringComparer.OrdinalIgnoreCase);
}
