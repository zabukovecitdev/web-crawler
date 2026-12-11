using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;

namespace SamoBot.Core.Api.Authentication;

public class ApiKeyAuthenticationHandler : AuthenticationHandler<AuthenticationSchemeOptions>
{
    public const string SchemeName = "ApiKey";
    public const string HeaderName = "X-Api-Key";
    public const string Owner = "api-key";
    private const string BearerPrefix = "Bearer ";

    private readonly IOptionsMonitor<ApiKeyOptions> _apiKeyOptions;

    public ApiKeyAuthenticationHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder,
        IOptionsMonitor<ApiKeyOptions> apiKeyOptions)
        : base(options, logger, encoder)
    {
        _apiKeyOptions = apiKeyOptions;
    }

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var keyHeader = PresentedKey(Request.Headers);
        if (keyHeader.Count == 0)
        {
            return Task.FromResult(AuthenticateResult.NoResult());
        }

        var expected = _apiKeyOptions.CurrentValue.Key;
        if (string.IsNullOrEmpty(expected))
        {
            return Task.FromResult(AuthenticateResult.Fail("API key not configured on server."));
        }

        if (keyHeader.Count != 1 || !KeysMatch(keyHeader[0], expected))
        {
            return Task.FromResult(AuthenticateResult.Fail("Invalid API key."));
        }

        var claims = new[]
        {
            new Claim(ClaimTypes.NameIdentifier, Owner),
            new Claim(ClaimTypes.Name, "API key")
        };
        var identity = new ClaimsIdentity(claims, Scheme.Name);
        var principal = new ClaimsPrincipal(identity);
        var ticket = new AuthenticationTicket(principal, Scheme.Name);
        return Task.FromResult(AuthenticateResult.Success(ticket));
    }

    public static bool PresentsKey(IHeaderDictionary headers) => PresentedKey(headers).Count > 0;

    private static StringValues PresentedKey(IHeaderDictionary headers)
    {
        if (headers.TryGetValue(HeaderName, out var key))
        {
            return key;
        }

        var authorization = headers.Authorization.ToString();
        return authorization.StartsWith(BearerPrefix, StringComparison.OrdinalIgnoreCase)
            ? new StringValues(authorization[BearerPrefix.Length..].Trim())
            : StringValues.Empty;
    }

    private static bool KeysMatch(string? candidate, string expected)
    {
        var left = SHA256.HashData(Encoding.UTF8.GetBytes(candidate ?? string.Empty));
        var right = SHA256.HashData(Encoding.UTF8.GetBytes(expected));
        return CryptographicOperations.FixedTimeEquals(left, right);
    }
}

public class ApiKeyOptions
{
    public const string SectionName = "Api";

    public string Key { get; set; } = string.Empty;
}
