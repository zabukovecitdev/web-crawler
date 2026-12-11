using System.Net.Http.Headers;
using Microsoft.Extensions.Options;
using SamoBot.Core.Contracts;

namespace SamoBot.Dashboard.Api.Hosting;

public sealed class CoreApiOptions
{
    public const string SectionName = "CoreApi";

    public string BaseUrl { get; set; } = string.Empty;

    public string Key { get; set; } = string.Empty;

    public int TimeoutSeconds { get; set; } = 30;
}

public sealed class CoreApiOptionsValidator : IValidateOptions<CoreApiOptions>
{
    public ValidateOptionsResult Validate(string? name, CoreApiOptions options)
    {
        if (!Uri.TryCreate(options.BaseUrl, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
        {
            return ValidateOptionsResult.Fail($"{CoreApiOptions.SectionName}:BaseUrl must be an absolute http or https URL.");
        }

        if (string.IsNullOrWhiteSpace(options.Key))
        {
            return ValidateOptionsResult.Fail($"{CoreApiOptions.SectionName}:Key must be set to the core API key.");
        }

        return options.TimeoutSeconds is < 1 or > 120
            ? ValidateOptionsResult.Fail($"{CoreApiOptions.SectionName}:TimeoutSeconds must be between 1 and 120.")
            : ValidateOptionsResult.Success;
    }
}

public static class CoreApiServiceCollectionExtensions
{
    public static IHttpClientBuilder AddCoreApiClient(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<CoreApiOptions>().Bind(configuration.GetSection(CoreApiOptions.SectionName)).ValidateOnStart();
        services.AddSingleton<IValidateOptions<CoreApiOptions>, CoreApiOptionsValidator>();
        return services.AddHttpClient<CoreApiClient>((provider, http) =>
        {
            var options = provider.GetRequiredService<IOptions<CoreApiOptions>>().Value;
            http.BaseAddress = new Uri(options.BaseUrl);
            http.Timeout = TimeSpan.FromSeconds(options.TimeoutSeconds);
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", options.Key);
        });
    }
}
