namespace SamoBot.Dashboard.Api.Authentication;

public static class AuthSchemes
{
    public const string Cookie = "Cookies";

    public const string CookieName = "samobot.session";
}

public static class AuthRoutes
{
    public const string GoogleSignIn = "/api/v1/auth/google";
}
