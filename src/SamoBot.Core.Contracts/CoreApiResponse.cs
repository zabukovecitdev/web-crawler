using System.Net;

namespace SamoBot.Core.Contracts;

public sealed record CoreApiResponse<T>(HttpStatusCode Status, T? Value, string? Problem)
{
    public bool IsSuccess => (int)Status is >= 200 and < 300;
}
