using FluentAssertions;
using SamoBot.Core.Crawling;

namespace SamoBot.Core.Tests.Crawling;

public class InFlightHoldTests
{
    private static readonly TimeSpan Cap = TimeSpan.FromMinutes(5);

    [Theory]
    [InlineData(20, 5, 25)]
    [InlineData(60, 5, 65)]
    [InlineData(10, 0, 10)]
    [InlineData(10, -3, 10)]
    [InlineData(280, 30, 300)]
    public void TheHoldIsTheRequestTimeoutPlusTheMarginAndNeverMoreThanTheCap(int requestSeconds, int marginSeconds, int expectedSeconds)
    {
        var hold = InFlightHold.Calculate(TimeSpan.FromSeconds(requestSeconds), TimeSpan.FromSeconds(marginSeconds), Cap);

        hold.Duration.Should().Be(TimeSpan.FromSeconds(expectedSeconds));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void ADeadlineThatIsTurnedOffGivesTheCap(int requestSeconds) =>
        InFlightHold.Calculate(TimeSpan.FromSeconds(requestSeconds), TimeSpan.FromSeconds(5), Cap).Duration.Should().Be(Cap);
}
