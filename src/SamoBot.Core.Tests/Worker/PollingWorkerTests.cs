using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using SamoBot.Core.Common;
using SamoBot.Core.Tests.Fakes;
using SamoBot.Core.Worker;

namespace SamoBot.Core.Tests.Worker;

public class PollingWorkerTests
{
    public sealed class Script
    {
        private int _calls;

        public Func<int, int> Behavior { get; set; } = _ => 0;

        public int Calls => Volatile.Read(ref _calls);

        public int Next() => Behavior(Interlocked.Increment(ref _calls));
    }

    public sealed class ScriptedHandler(Script script) : IWorkHandler
    {
        public Task<int> HandleBatch(CancellationToken ct) => Task.FromResult(script.Next());
    }

    public sealed class Gate
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool SawCancellation { get; set; }

        public int Batches { get; set; }
    }

    public sealed class GatedHandler(Gate gate) : IWorkHandler
    {
        public async Task<int> HandleBatch(CancellationToken ct)
        {
            gate.Batches++;
            gate.Entered.TrySetResult();
            try
            {
                await gate.Release.Task.WaitAsync(ct);
                return 1;
            }
            catch (OperationCanceledException)
            {
                gate.SawCancellation = true;
                throw;
            }
        }
    }

    private readonly FakeTimeProvider _time = new(TestData.Now);
    private readonly Script _script = new();
    private readonly Gate _gate = new();
    private readonly LoopHeartbeats _heartbeats;

    public PollingWorkerTests()
    {
        _heartbeats = new LoopHeartbeats(_time);
    }

    private PollingWorker<THandler> Worker<THandler>()
        where THandler : class, IWorkHandler
    {
        var provider = new ServiceCollection()
            .AddSingleton(_script)
            .AddSingleton(_gate)
            .AddScoped<THandler>()
            .BuildServiceProvider();
        return new PollingWorker<THandler>(
            provider.GetRequiredService<IServiceScopeFactory>(),
            _heartbeats,
            _time,
            NullLogger<PollingWorker<THandler>>.Instance);
    }

    private PollingWorker<ScriptedHandler> Worker() => Worker<ScriptedHandler>();

    private static async Task Eventually(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(5);
        }

        condition().Should().BeTrue("the condition must hold within 5 seconds");
    }

    private async Task AdvanceUntil(Func<bool> condition, TimeSpan step)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            _time.Advance(step);
            await Task.Delay(5);
        }
    }

    [Fact]
    public async Task ExecuteAsyncWhenTheHandlerThrowsLogsAndTriesAgainAfterTheErrorDelay()
    {
        _script.Behavior = call => call == 1 ? throw new InvalidOperationException("boom") : 0;
        using var worker = Worker();

        await worker.StartAsync(default);
        await Eventually(() => _script.Calls == 1);
        await Task.Delay(50);
        _script.Calls.Should().Be(1, "the worker waits after an error");
        await AdvanceUntil(() => _script.Calls >= 2, PollingDelays.Error);
        await worker.StopAsync(default);

        _script.Calls.Should().BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task ExecuteAsyncWhenABatchHasNoWorkWaitsTheIdleDelay()
    {
        using var worker = Worker();

        await worker.StartAsync(default);
        await Eventually(() => _script.Calls == 1);
        await Task.Delay(50);
        _script.Calls.Should().Be(1);
        await AdvanceUntil(() => _script.Calls >= 2, PollingDelays.Idle);
        await worker.StopAsync(default);

        _script.Calls.Should().BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task ExecuteAsyncWhenABatchHasWorkRunsTheNextBatchWithoutWaiting()
    {
        _script.Behavior = _ => 5;
        using var worker = Worker();

        await worker.StartAsync(default);
        await Eventually(() => _script.Calls >= 20);
        await worker.StopAsync(default);

        _script.Calls.Should().BeGreaterThanOrEqualTo(20);
    }

    [Fact]
    public async Task StopAsyncEndsTheLoop()
    {
        using var worker = Worker();
        await worker.StartAsync(default);
        await Eventually(() => _script.Calls >= 1);

        await worker.StopAsync(default);

        worker.ExecuteTask!.IsCompleted.Should().BeTrue();
    }

    [Fact]
    public async Task StopAsyncLetsTheRunningBatchFinishAndClaimsNoNewBatch()
    {
        using var worker = Worker<GatedHandler>();
        await worker.StartAsync(default);
        await _gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var stopping = worker.StopAsync(default);
        await Task.Delay(50);
        stopping.IsCompleted.Should().BeFalse("the batch in progress may finish");
        _gate.Release.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(5));

        _gate.SawCancellation.Should().BeFalse();
        _gate.Batches.Should().Be(1);
        worker.ExecuteTask!.IsCompleted.Should().BeTrue();
    }

    [Fact]
    public async Task StopAsyncCancelsTheRunningBatchWhenTheShutdownTimeoutRunsOut()
    {
        using var worker = Worker<GatedHandler>();
        await worker.StartAsync(default);
        await _gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var shutdownTimeout = new CancellationTokenSource();

        var stopping = worker.StopAsync(shutdownTimeout.Token);
        await shutdownTimeout.CancelAsync();
        await stopping.WaitAsync(TimeSpan.FromSeconds(5));
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5));

        _gate.SawCancellation.Should().BeTrue();
        _gate.Batches.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsyncBeatsAfterEachBatchAndForgetsTheLoopWhenItStops()
    {
        using var worker = Worker();
        await worker.StartAsync(default);
        await Eventually(() => _script.Calls >= 1);

        _time.Advance(TimeSpan.FromMinutes(1));
        await Eventually(() => _script.Calls >= 2);
        await Eventually(() => _heartbeats.SilentSince(_time.GetUtcNow() - TimeSpan.FromSeconds(1)).Count == 0);
        await worker.StopAsync(default);

        _heartbeats.SilentSince(DateTimeOffset.MaxValue).Should().BeEmpty();
    }
}
