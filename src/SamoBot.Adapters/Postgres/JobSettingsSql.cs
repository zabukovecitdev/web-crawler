namespace SamoBot.Adapters.Postgres;

internal static class JobSettingsSql
{
    public const string MaxUrls = """(j."Settings" ->> 'maxUrls')::int""";
    public const string FollowExternalLinks = """COALESCE((j."Settings" ->> 'followExternalLinks')::boolean, false)""";
    public const string SeedFromSitemap = """COALESCE((j."Settings" ->> 'seedFromSitemap')::boolean, false)""";
}
