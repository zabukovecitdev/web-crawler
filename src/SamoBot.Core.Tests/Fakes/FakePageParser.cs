using SamoBot.Core.Domain;
using SamoBot.Core.Ports;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakePageParser(ParsedPage page) : IPageParser
{
    public ParsedPage Parse(Stream content, string? contentType) => page;
}
