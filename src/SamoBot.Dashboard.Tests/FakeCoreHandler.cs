using System.Net;
using System.Text;

namespace SamoBot.Dashboard.Tests;

public sealed class FakeCoreHandler : HttpMessageHandler
{
    public List<HttpRequestMessage> Requests { get; } = [];

    public List<string?> Bodies { get; } = [];

    public HttpStatusCode Status { get; set; } = HttpStatusCode.OK;

    public string Body { get; set; } = "{}";

    public string ContentType { get; set; } = "application/json";

    public bool Unreachable { get; set; }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        Requests.Add(request);
        Bodies.Add(request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken));
        if (Unreachable)
        {
            throw new HttpRequestException("Connection refused");
        }

        return new HttpResponseMessage(Status) { Content = new StringContent(Body, Encoding.UTF8, ContentType) };
    }
}
