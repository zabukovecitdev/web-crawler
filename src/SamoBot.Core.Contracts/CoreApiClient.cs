using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace SamoBot.Core.Contracts;

public sealed class CoreApiClient(HttpClient http)
{
    public const string BasePath = "v1/crawls";
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public Task<CoreApiResponse<CrawlListDto>> List(string? cursor, int? limit, CancellationToken ct) =>
        Send<CrawlListDto>(new HttpRequestMessage(HttpMethod.Get, BasePath + Query(("cursor", cursor), ("limit", Text(limit)))), ct);

    public Task<CoreApiResponse<CrawlDto>> Start(StartCrawlBody body, CancellationToken ct) =>
        Send<CrawlDto>(new HttpRequestMessage(HttpMethod.Post, BasePath) { Content = JsonContent.Create(body, options: Json) }, ct);

    public Task<CoreApiResponse<CrawlDto>> Get(Guid id, CancellationToken ct) =>
        Send<CrawlDto>(new HttpRequestMessage(HttpMethod.Get, $"{BasePath}/{id}"), ct);

    public Task<CoreApiResponse<ContentDto>> Content(Guid id, string? cursor, int? limit, CancellationToken ct) =>
        Send<ContentDto>(new HttpRequestMessage(HttpMethod.Get, $"{BasePath}/{id}/content" + Query(("cursor", cursor), ("limit", Text(limit)))), ct);

    public Task<CoreApiResponse<CrawlDto>> Cancel(Guid id, CancellationToken ct) =>
        Send<CrawlDto>(new HttpRequestMessage(HttpMethod.Delete, $"{BasePath}/{id}"), ct);

    private static string? Text(int? value) => value?.ToString(CultureInfo.InvariantCulture);

    public static string Query(params (string Name, string? Value)[] parts)
    {
        var pairs = parts.Where(p => !string.IsNullOrEmpty(p.Value)).Select(p => $"{p.Name}={Uri.EscapeDataString(p.Value!)}").ToList();
        return pairs.Count == 0 ? string.Empty : "?" + string.Join('&', pairs);
    }

    private async Task<HttpResponseMessage?> TrySend(HttpRequestMessage request, CancellationToken ct)
    {
        try
        {
            return await http.SendAsync(request, ct);
        }
        catch (HttpRequestException)
        {
            return null;
        }
    }

    private async Task<CoreApiResponse<T>> Send<T>(HttpRequestMessage request, CancellationToken ct)
    {
        using (request)
        using (var response = await TrySend(request, ct))
        {
            if (response is null)
            {
                return new CoreApiResponse<T>(HttpStatusCode.BadGateway, default, null);
            }

            if (!response.IsSuccessStatusCode)
            {
                var problem = await response.Content.ReadAsStringAsync(ct);
                return new CoreApiResponse<T>(response.StatusCode, default, string.IsNullOrWhiteSpace(problem) ? null : problem);
            }

            var value = await response.Content.ReadFromJsonAsync<T>(Json, ct);
            return new CoreApiResponse<T>(response.StatusCode, value, null);
        }
    }
}
