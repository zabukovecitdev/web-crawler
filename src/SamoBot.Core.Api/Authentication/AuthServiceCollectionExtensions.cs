using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;

namespace SamoBot.Core.Api.Authentication;

public static class AuthServiceCollectionExtensions
{
    public static IServiceCollection AddSamoBotAuth(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<ApiKeyOptions>()
            .Bind(configuration.GetSection(ApiKeyOptions.SectionName))
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<ApiKeyOptions>, ApiKeyOptionsValidator>();

        services.AddAuthentication(ApiKeyAuthenticationHandler.SchemeName)
            .AddScheme<AuthenticationSchemeOptions, ApiKeyAuthenticationHandler>(
                ApiKeyAuthenticationHandler.SchemeName, _ => { });
        services.AddAuthorization();
        return services;
    }

    public static IApplicationBuilder UseSamoBotAuthentication(this IApplicationBuilder app) =>
        app.UseAuthentication();

    public static IApplicationBuilder UseSamoBotAuthorization(this IApplicationBuilder app) =>
        app.UseAuthorization();
}
