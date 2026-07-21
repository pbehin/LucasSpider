using System;
using System.Linq;
using System.Threading.Tasks;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler;
using LucasSpider.Scheduler.Component;
using Xunit;

namespace LucasSpider.Tests;

public sealed class SpiderPriorityPromotionFlowTests
{
    [Fact]
    public async Task RegularAAndBThenBulkB_PublishesOnlyBulkBOnce_AndIgnoresPostClaimBulk()
    {
        var owner = Guid.NewGuid().ToString("N");
        var hasher = new RequestHasher(new MurmurHashAlgorithmService());
        var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), hasher);
        using var active = new RequestedQueue();
        await scheduler.InitializeAsync(owner);
        await scheduler.EnqueueAsync([
            new Request("https://example.test/a") { Owner = owner, Priority = 1, Timeout = 2_000 },
            new Request("https://example.test/b") { Owner = owner, Priority = 1, Timeout = 2_000 }
        ]);
        await scheduler.EnqueueAsync([new Request("https://example.test/b") { Owner = owner, Priority = 0, Timeout = 2_000 }]);

        Request[] dispatches = (await scheduler.DequeueAsync(2)).ToArray();
        Request promoted = dispatches.Single(request => request.RequestUri.AbsolutePath == "/b");
        promoted.AttemptId = Guid.NewGuid();

        Assert.Equal(2, dispatches.Length);
        Assert.Equal(0, dispatches[0].Priority);
        Assert.True(active.Enqueue(promoted));
        Assert.Equal(0, await scheduler.EnqueueAsync([new Request("https://example.test/b") { Owner = owner, Priority = 0, Timeout = 2_000 }]));
        Assert.Same(promoted, active.Dequeue(promoted.AttemptId, promoted.Hash));
        await scheduler.SuccessAsync(promoted);
        Assert.Equal(0, active.Count);
        Assert.Equal(0, await scheduler.GetTotalAsync());
        Assert.True(scheduler.IsEmpty());
    }
}
