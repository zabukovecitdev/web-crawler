using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using SamoBot.Core.Common;

namespace SamoBot.Core.Worker;

public sealed partial class PollingWorker<THandler>(
    IServiceScopeFactory scopes,
    LoopHeartbeats heartbeats,
    TimeProvider timeProvider,
    ILogger<PollingWorker<THandler>> logger) : BackgroundService
    where THandler : IWorkHandler
{
    private static readonly string Loop = typeof(THandler).Name;

    private readonly CancellationTokenSource _abort = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        heartbeats.Beat(Loop);
        try
        {
            await RunUntilStopped(stoppingToken);
        }
        finally
        {
            heartbeats.Stopped(Loop);
        }
    }

    private async Task RunUntilStopped(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var delay = await RunBatch(_abort.Token);
            heartbeats.Beat(Loop);
            if (delay > TimeSpan.Zero)
            {
                await WaitFor(delay, stoppingToken);
            }
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await base.StopAsync(cancellationToken);
        }
        finally
        {
            if (ExecuteTask is { IsCompleted: false })
            {
                LogBatchAborted(Loop);
                await _abort.CancelAsync();
            }
        }
    }

    public override void Dispose()
    {
        _abort.Dispose();
        base.Dispose();
    }

    private async Task<TimeSpan> RunBatch(CancellationToken ct)
    {
        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var processed = await scope.ServiceProvider.GetRequiredService<THandler>().HandleBatch(ct);
            return processed == 0 ? PollingDelays.Idle : TimeSpan.Zero;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            LogBatchFailed(ex, Loop);
            return PollingDelays.Error;
        }
        catch (OperationCanceledException)
        {
            return TimeSpan.Zero;
        }
    }

    private async Task WaitFor(TimeSpan delay, CancellationToken ct) =>
        await Task.Delay(delay, timeProvider, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

    [LoggerMessage(EventId = 1, Level = LogLevel.Error, Message = "The batch of {Handler} failed. The worker retries after a delay.")]
    private partial void LogBatchFailed(Exception exception, string handler);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "The shutdown timeout ran out before the batch of {Handler} finished. The batch is cancelled; its leases expire and the work is claimed again.")]
    private partial void LogBatchAborted(string handler);
}
