using SamoBot.Core.Domain;
using SamoBot.Core.Jobs;

namespace SamoBot.Core.Tests.Fakes;

public static class TestJobs
{
    public static readonly CrawlLimits Limits = new();

    public static CrawlRequestSpec Spec(string url = "https://a.example/", string scope = "page", string conversation = "conv-1", int? maxPages = null)
    {
        var (spec, errors) = CrawlRequestValidator.Validate(new CrawlRequest(conversation, url, scope, maxPages, null), Limits);
        return spec ?? throw new InvalidOperationException(string.Join(", ", errors.Values));
    }

    public static CrawlJob Page(string url = "https://a.example/", string conversation = "conv-1") =>
        CrawlJob.Create(Spec(url, "page", conversation), "owner", TestData.Now, Limits.Retention);

    public static CrawlJob Site(string url = "https://a.example/", int maxPages = 10) =>
        CrawlJob.Create(Spec(url, "site", maxPages: maxPages), "owner", TestData.Now, Limits.Retention);

    public static CrawlJob WithStatus(CrawlJob job, CrawlJobStatus status)
    {
        typeof(CrawlJob).GetProperty(nameof(CrawlJob.Status))!.SetValue(job, status);
        return job;
    }
}
