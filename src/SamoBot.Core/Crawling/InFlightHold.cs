namespace SamoBot.Core.Crawling;

public sealed record InFlightHold(TimeSpan Duration)
{
    public static InFlightHold Calculate(TimeSpan requestTimeout, TimeSpan margin, TimeSpan cap)
    {
        if (requestTimeout <= TimeSpan.Zero)
        {
            return new InFlightHold(cap);
        }

        var hold = requestTimeout + (margin > TimeSpan.Zero ? margin : TimeSpan.Zero);
        return new InFlightHold(hold <= cap ? hold : cap);
    }
}
