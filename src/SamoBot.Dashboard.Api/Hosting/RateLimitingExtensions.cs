using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Claims;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.RateLimiting;

namespace SamoBot.Dashboard.Api.Hosting;

public static class RateLimitingExtensions
{
    public const string SignInPolicy = "auth-signin";

    private const int MinimumBurst = 3;

    private const int FallbackRetryAfterSeconds = 60;

    public static IServiceCollection AddDashboardRateLimiting(this IServiceCollection services, IConfiguration configuration)
    {
        var limits = RateLimitOptions.From(configuration.GetSection(RateLimitOptions.SectionName));
        services.AddRateLimiter(options =>
        {
            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
            options.OnRejected = WriteRejectionAsync;
            options.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(context => Partition(context, limits));
            options.AddPolicy<string>(SignInPolicy, context =>
                RateLimitPartition.GetTokenBucketLimiter($"signin:{ClientKey(context)}", _ => Bucket(limits.SignInPermitsPerMinute)));
        });
        return services;
    }

    public static string ClientKey(HttpContext context)
    {
        var address = context.Connection.RemoteIpAddress;
        if (address is null)
        {
            return "unknown";
        }

        if (address.IsIPv4MappedToIPv6)
        {
            address = address.MapToIPv4();
        }

        if (address.AddressFamily != AddressFamily.InterNetworkV6)
        {
            return address.ToString();
        }

        var bytes = address.GetAddressBytes();
        Array.Clear(bytes, 8, bytes.Length - 8);
        return $"{new IPAddress(bytes)}/64";
    }

    private static RateLimitPartition<string> Partition(HttpContext context, RateLimitOptions limits)
    {
        var user = context.User.Identity?.IsAuthenticated == true ? context.User.FindFirstValue(ClaimTypes.NameIdentifier) : null;
        return user is not null
            ? RateLimitPartition.GetTokenBucketLimiter($"user:{user}", _ => Bucket(limits.UserPermitsPerMinute))
            : RateLimitPartition.GetTokenBucketLimiter($"anonymous:{ClientKey(context)}", _ => Bucket(limits.AnonymousPermitsPerMinute));
    }

    private static TokenBucketRateLimiterOptions Bucket(int permitsPerMinute) => new()
    {
        TokenLimit = Math.Max(MinimumBurst, permitsPerMinute / 5),
        TokensPerPeriod = 1,
        ReplenishmentPeriod = TimeSpan.FromSeconds(60d / permitsPerMinute),
        QueueLimit = 0,
        AutoReplenishment = true
    };

    private static async ValueTask WriteRejectionAsync(OnRejectedContext context, CancellationToken cancellationToken)
    {
        var retryAfter = context.Lease.TryGetMetadata(MetadataName.RetryAfter, out var delay)
            ? Math.Max(1, (int)Math.Ceiling(delay.TotalSeconds))
            : FallbackRetryAfterSeconds;
        context.HttpContext.Response.Headers.RetryAfter = retryAfter.ToString(CultureInfo.InvariantCulture);
        await context.HttpContext.Response.WriteAsJsonAsync(new
        {
            title = "Too many requests",
            status = StatusCodes.Status429TooManyRequests,
            detail = $"Slow down and retry in {retryAfter} seconds."
        }, cancellationToken);
    }
}
