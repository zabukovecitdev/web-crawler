using SamoBot.Core.Domain;

namespace SamoBot.Tests.Fakes;

public static class TestJobs
{
    public static CrawlJob From(CrawlSettings settings, CrawlJobStatus status = CrawlJobStatus.Pending, string mode = CrawlPresetOptions.Custom)
    {
        var job = new CrawlJob
        {
            Id = 5,
            Token = Guid.NewGuid(),
            Mode = mode,
            SeedUrls = ["https://a.example/"],
            AllowedHosts = ["a.example"],
            Settings = settings,
            CreatedAt = TestData.Now
        };
        Move(job, status);
        return job;
    }

    private static void Move(CrawlJob job, CrawlJobStatus status)
    {
        switch (status)
        {
            case CrawlJobStatus.Running:
                job.Start(TestData.Now);
                break;
            case CrawlJobStatus.Paused:
                job.Start(TestData.Now);
                job.Pause(TestData.Now);
                break;
            case CrawlJobStatus.Completed:
                job.Complete(TestData.Now);
                break;
            case CrawlJobStatus.Cancelled:
                job.Cancel(TestData.Now);
                break;
        }
    }
}
