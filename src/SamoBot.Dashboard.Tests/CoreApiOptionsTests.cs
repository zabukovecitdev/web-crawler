using FluentAssertions;
using SamoBot.Dashboard.Api.Hosting;

namespace SamoBot.Dashboard.Tests;

public class CoreApiOptionsTests
{
    private static readonly CoreApiOptionsValidator Validator = new();

    [Fact]
    public void AValidConfigurationPasses()
    {
        Validator.Validate(null, new CoreApiOptions { BaseUrl = "http://api:8080", Key = "k" }).Succeeded.Should().BeTrue();
    }

    [Theory]
    [InlineData("")]
    [InlineData("api:8080")]
    [InlineData("ftp://api")]
    public void TheBaseUrlMustBeAnAbsoluteHttpUrl(string url)
    {
        Validator.Validate(null, new CoreApiOptions { BaseUrl = url, Key = "k" }).FailureMessage.Should().Contain("BaseUrl");
    }

    [Fact]
    public void TheKeyIsRequired()
    {
        Validator.Validate(null, new CoreApiOptions { BaseUrl = "http://api:8080", Key = " " }).FailureMessage.Should().Contain("Key");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(121)]
    public void TheTimeoutMustBeReasonable(int seconds)
    {
        var options = new CoreApiOptions { BaseUrl = "http://api:8080", Key = "k", TimeoutSeconds = seconds };

        Validator.Validate(null, options).FailureMessage.Should().Contain("TimeoutSeconds");
    }
}
