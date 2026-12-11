using FluentAssertions;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Tests.Jobs;

public class ContentCursorTests
{
    [Theory]
    [InlineData(0L)]
    [InlineData(1L)]
    [InlineData(9_876_543_210L)]
    public void ACursorRoundTripsTheLastId(long id)
    {
        ContentCursor.TryDecode(ContentCursor.Encode(id), out var decoded).Should().BeTrue();

        decoded.Should().Be(id);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void NoCursorStartsAtTheBeginning(string? cursor)
    {
        ContentCursor.TryDecode(cursor, out var decoded).Should().BeTrue();

        decoded.Should().Be(0);
    }

    [Theory]
    [InlineData("!!!")]
    [InlineData("LTE")]
    [InlineData("YWJj")]
    public void AForeignCursorIsRejected(string cursor) => ContentCursor.TryDecode(cursor, out _).Should().BeFalse();
}
