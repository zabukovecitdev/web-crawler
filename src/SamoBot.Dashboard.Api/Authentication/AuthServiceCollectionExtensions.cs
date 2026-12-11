using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.Extensions.DependencyInjection.Extensions;
using SamoBot.Dashboard.Api.Hosting;

namespace SamoBot.Dashboard.Api.Authentication;

public static class AuthServiceCollectionExtensions
{
    public static IServiceCollection AddDashboardAuth(
        this IServiceCollection services, IConfiguration configuration, IHostEnvironment environment)
    {
        services.Configure<DashboardCorsOptions>(configuration.GetSection(DashboardCorsOptions.SectionName));
        services.Configure<AuthOptions>(configuration.GetSection(AuthOptions.SectionName));
        services.Configure<GoogleAuthOptions>(configuration.GetSection(GoogleAuthOptions.SectionName));
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<EmailAllowlist>();
        services.AddSingleton<IGoogleTokenValidator, GoogleTokenValidator>();
        services.AddHostedService<AllowlistStartupCheck>();

        services.AddAuthentication(AuthSchemes.Cookie)
            .AddCookie(AuthSchemes.Cookie, options => ConfigureCookie(options, SecurePolicy(configuration, environment)));
        services.AddAuthorization();
        return services;
    }

    public static IApplicationBuilder UseDashboardAuthorization(this IApplicationBuilder app)
    {
        app.UseMiddleware<OriginCheckMiddleware>();
        app.UseMiddleware<CsrfHeaderMiddleware>();
        app.UseAuthorization();
        return app;
    }

    private static CookieSecurePolicy SecurePolicy(IConfiguration configuration, IHostEnvironment environment)
    {
        var allowInsecure = configuration.GetValue<bool>($"{AuthOptions.SectionName}:{nameof(AuthOptions.AllowInsecureCookie)}");
        return environment.IsDevelopment() || allowInsecure
            ? CookieSecurePolicy.SameAsRequest
            : CookieSecurePolicy.Always;
    }

    private static void ConfigureCookie(CookieAuthenticationOptions options, CookieSecurePolicy securePolicy)
    {
        options.Cookie.Name = AuthSchemes.CookieName;
        options.Cookie.HttpOnly = true;
        options.Cookie.SameSite = SameSiteMode.Lax;
        options.Cookie.SecurePolicy = securePolicy;
        options.ExpireTimeSpan = TimeSpan.FromHours(8);
        options.SlidingExpiration = true;
        options.Events.OnValidatePrincipal = SessionValidation.ValidateAsync;
        options.Events.OnRedirectToLogin = context => RespondWith(context, StatusCodes.Status401Unauthorized);
        options.Events.OnRedirectToAccessDenied = context => RespondWith(context, StatusCodes.Status403Forbidden);
    }

    private static Task RespondWith(RedirectContext<CookieAuthenticationOptions> context, int status)
    {
        context.Response.StatusCode = status;
        return Task.CompletedTask;
    }
}
