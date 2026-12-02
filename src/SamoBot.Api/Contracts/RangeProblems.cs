namespace SamoBot.Api.Contracts;

public static class RangeProblems
{
    public static string? Of(string field, int? value, int min, int max) =>
        value is { } number && (number < min || number > max) ? $"The {field} must be between {min} and {max}." : null;
}
