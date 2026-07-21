using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler;
using LucasSpider.Scheduler.Component;
using Xunit;

namespace LucasSpider.Tests
{
	public class QueueSchedulerTests
	{
		private static readonly RequestHasher _hashAlgorithm = new(new MurmurHashAlgorithmService());

		[Fact]
		public async Task AsyncDuplicateAdmission_DoesNotBlockIsEmptyOrDispose()
		{
			var duplicateRemover = new GatedDuplicateRemover();
			var scheduler = new QueueDistinctBfsScheduler(duplicateRemover, _hashAlgorithm);
			await scheduler.InitializeAsync("gate-owner");
			Task enqueue = scheduler.EnqueueAsync([new Request("https://example.test/gate") { Owner = "gate-owner" }]);
			await duplicateRemover.Entered.Task;

			Assert.True(scheduler.IsEmpty());
			scheduler.Dispose();
			duplicateRemover.Release.TrySetResult(null);
			await enqueue;
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task AsyncDerivedDequeue_DoesNotSynchronouslyBlockThePhysicalGate()
		{
			var scheduler = new YieldingScheduler(_hashAlgorithm);
			Task<IEnumerable<Request>> dequeue = scheduler.DequeueAsync();
			await scheduler.Entered.Task;

			Assert.False(scheduler.IsEmpty());
			scheduler.Dispose();
			scheduler.Release.TrySetResult(null);
			Assert.Empty(await dequeue);
			await scheduler.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(2));
		}

		[Fact]
		public async Task YieldingPushCrossingDispose_IsCleanedAfterTheOwnedOperationCompletes()
		{
			var scheduler = new YieldingPushScheduler(_hashAlgorithm);
			Task<int> enqueue = scheduler.EnqueueAsync([new Request("https://example.test/dispose-push") { Owner = "dispose-push" }]);
			await scheduler.Entered.Task;
			scheduler.Dispose();
			scheduler.Release.TrySetResult(null);
			await enqueue;
			await scheduler.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(2));
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task PriorityAdmission_ReturnsExactAcceptedInputIdentitiesInAdmissionOrder()
		{
			const string owner = "priority-exact-admission";
			using var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			var regular = new Request("https://example.test/exact-admission") { Owner = owner, Priority = 1 };
			var duplicate = new Request("https://example.test/exact-admission") { Owner = owner, Priority = 1 };
			var bulk = new Request("https://example.test/exact-admission") { Owner = owner, Priority = 0 };

			IReadOnlyList<Request> accepted = await scheduler.EnqueueWithResultAsync([regular, duplicate, bulk]);

			Assert.Collection(accepted,
				request => Assert.Same(regular, request),
				request => Assert.Same(bulk, request));
		}

		[Fact]
		public async Task EveryBuiltInAdmissionScheduler_CancellationAfterFirstTransfer_ReturnsExactOwnedPrefix()
		{
			foreach (IScheduler scheduler in CreateBuiltInSchedulers())
			{
				using (scheduler)
				{
					const string owner = "cancellation-prefix";
					await scheduler.InitializeAsync(owner);
					using var cancellation = new CancellationTokenSource();
					var first = new Request($"https://example.test/cancellation-prefix/{scheduler.GetType().Name}/first") { Owner = owner };
					var second = new Request($"https://example.test/cancellation-prefix/{scheduler.GetType().Name}/second") { Owner = owner };

					IReadOnlyList<Request> accepted = await ((IAdmissionScheduler)scheduler)
						.EnqueueWithResultAsync(CancelBeforeSecondItem(first, second, cancellation), cancellation.Token);

					Assert.Collection(accepted, request => Assert.Same(first, request));
				}
			}
		}

		[Fact]
		public async Task DistinctAdmission_CancellationWhileWaitingForPhysicalGate_DoesNotLeaveDuplicateGhost()
		{
			foreach (SchedulerBase scheduler in new SchedulerBase[]
			{
				new QueueDistinctBfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm),
				new QueueDistinctBfsScheduler(new BloomFilterDuplicateRemover(new BloomFilterOptions { FalsePositiveProbability = 0.01, ExpectedInsertions = 100 }), _hashAlgorithm)
			})
			{
				using (scheduler)
				{
					const string owner = "gate-cancellation";
					await scheduler.InitializeAsync(owner);
					var gate = (System.Threading.SemaphoreSlim)typeof(SchedulerBase).GetField("_physicalOperationGate", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(scheduler)!;
					await gate.WaitAsync();
					using var cancellation = new CancellationTokenSource();
					var request = new Request($"https://example.test/gate-cancellation/{scheduler.GetType().Name}") { Owner = owner };
					Task<IReadOnlyList<Request>> blocked = scheduler.EnqueueWithResultAsync([request], cancellation.Token);
					cancellation.Cancel();
					await Assert.ThrowsAnyAsync<OperationCanceledException>(() => blocked);
					gate.Release();

					IReadOnlyList<Request> retry = await scheduler.EnqueueWithResultAsync([request]);
					Assert.Same(request, Assert.Single(retry));
				}
			}
		}

		[Fact]
		public async Task PrioritySchedulerDispose_RejectsOrdinaryAndContinuationAdmissionAndDrainsPhysicalWork()
		{
			const string owner = "priority-dispose-sequential";
			var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			Assert.Equal(1, await scheduler.EnqueueAsync([new Request("https://example.test/dispose-sequential") { Owner = owner, Priority = 1 }]));

			scheduler.Dispose();

			Assert.Equal(0, await scheduler.EnqueueAsync([new Request("https://example.test/dispose-sequential-new") { Owner = owner, Priority = 1 }]));
			Assert.Equal(0, await ((IContinuationScheduler)scheduler).EnqueueContinuationAsync([new Request("https://example.test/dispose-sequential") { Owner = owner, Priority = 1, Hash = "dispose-continuation", SchedulerVersion = 1 }]));
			Assert.Equal(0, await scheduler.GetTotalAsync());
			Assert.Equal(0, PhysicalRequestCount(scheduler));
			Assert.Empty(await scheduler.DequeueAsync());
		}

		[Fact]
		public async Task PrioritySchedulerDispose_CrossingGatedAdmissionsLeavesNoLogicalOrPhysicalWork()
		{
			const string owner = "priority-dispose-concurrent";
			var scheduler = new GatedPriorityScheduler(_hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			Task<int>[] admissions = Enumerable.Range(0, 16)
				.Select(index => scheduler.EnqueueAsync([new Request($"https://example.test/dispose-concurrent/{index}") { Owner = owner, Priority = 1 }]))
				.ToArray();
			await scheduler.Entered.Task;

			scheduler.Dispose();
			scheduler.Release.TrySetResult(null);
			Assert.All(await Task.WhenAll(admissions), admitted => Assert.Equal(0, admitted));
			Assert.Equal(0, await scheduler.GetTotalAsync());
			Assert.Equal(0, PhysicalRequestCount(scheduler));
			Assert.Empty(await scheduler.DequeueAsync());
		}

		[Fact]
		public async Task ResetAfterPromotion_UsesMonotonicGenerationAndSkipsRetainedStalePhysicalRequest()
		{
			const string owner = "priority-reset-generation";
			using var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			var regular = new Request("https://example.test/reset-generation") { Owner = owner, Priority = 1, Agent = "stale-v1" };
			var promoted = new Request("https://example.test/reset-generation") { Owner = owner, Priority = 0, Agent = "claimed-v2" };
			var replacement = new Request("https://example.test/reset-generation") { Owner = owner, Priority = 1, Agent = "new-generation" };

			Assert.Equal(1, await scheduler.EnqueueAsync([regular]));
			Assert.Equal(1, await scheduler.EnqueueAsync([promoted]));
			var terminal = Assert.Single(await scheduler.DequeueAsync());
			await scheduler.FailAsync(terminal);
			await scheduler.ResetDuplicateCheckForRequestAsync(terminal);
			Assert.Equal(1, await scheduler.EnqueueAsync([replacement]));

			var claimed = Assert.Single(await scheduler.DequeueAsync(3));
			Assert.Equal("new-generation", claimed.Agent);
			Assert.True(claimed.SchedulerVersion > terminal.SchedulerVersion);
			Assert.Empty(await scheduler.DequeueAsync());
		}

		[Fact]
		public async Task StaleReset_CannotEraseNewerSameHashAdmission()
		{
			const string owner = "priority-stale-reset";
			using var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			var original = new Request("https://example.test/stale-reset") { Owner = owner };
			Assert.Equal(1, await scheduler.EnqueueAsync([original]));
			var completed = Assert.Single(await scheduler.DequeueAsync());
			await scheduler.SuccessAsync(completed);
			await scheduler.ResetDuplicateCheckForRequestAsync(completed);
			var replacement = new Request("https://example.test/stale-reset") { Owner = owner, Agent = "replacement" };
			Assert.Equal(1, await scheduler.EnqueueAsync([replacement]));

			await scheduler.ResetDuplicateCheckForRequestAsync(completed);

			var claimed = Assert.Single(await scheduler.DequeueAsync());
			Assert.Equal("replacement", claimed.Agent);
			Assert.True(claimed.SchedulerVersion > completed.SchedulerVersion);
		}

		[Fact]
		public async Task QueueBfs_DequeuesExactFifoSequenceAndCount()
		{
			var scheduler = new QueueBfsScheduler(_hashAlgorithm);
			var requests = CreateOrderedRequests("queue-bfs");
			await scheduler.EnqueueAsync(requests);

			var dequeued = (await scheduler.DequeueAsync(3)).ToArray();

			Assert.Equal(requests.Take(3).Select(x => x.RequestUri), dequeued.Select(x => x.RequestUri));
			Assert.Equal(2, (await scheduler.DequeueAsync(10)).Count());
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task QueueDfs_DequeuesExactLifoSequenceAndCount()
		{
			var scheduler = new QueueDfsScheduler(_hashAlgorithm);
			var requests = CreateOrderedRequests("queue-dfs");
			await scheduler.EnqueueAsync(requests);

			var dequeued = (await scheduler.DequeueAsync(3)).ToArray();

			Assert.Equal(requests.Reverse().Take(3).Select(x => x.RequestUri), dequeued.Select(x => x.RequestUri));
			Assert.Equal(2, (await scheduler.DequeueAsync(10)).Count());
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task QueueDistinctBfs_DequeuesExactFifoSequenceAndCount()
		{
			const string owner = "exact-distinct-bfs";
			var scheduler = new QueueDistinctBfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			var requests = CreateOrderedRequests(owner);
			await scheduler.InitializeAsync(owner);
			await scheduler.EnqueueAsync(requests);

			var dequeued = (await scheduler.DequeueAsync(3)).ToArray();

			Assert.Equal(requests.Take(3).Select(x => x.RequestUri), dequeued.Select(x => x.RequestUri));
			Assert.Equal(2, (await scheduler.DequeueAsync(10)).Count());
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task QueueDistinctDfs_DequeuesExactLifoSequenceAndCount()
		{
			const string owner = "exact-distinct-dfs";
			var scheduler = new QueueDistinctDfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			var requests = CreateOrderedRequests(owner);
			await scheduler.InitializeAsync(owner);
			await scheduler.EnqueueAsync(requests);

			var dequeued = (await scheduler.DequeueAsync(3)).ToArray();

			Assert.Equal(requests.Reverse().Take(3).Select(x => x.RequestUri), dequeued.Select(x => x.RequestUri));
			Assert.Equal(2, (await scheduler.DequeueAsync(10)).Count());
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public async Task RegularThenBulk_PromotesPendingAndSkipsStaleVersion()
		{
			var ownerId = Guid.NewGuid().ToString("N");
			var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(ownerId);
			await scheduler.EnqueueAsync(new[]
			{
				new Request("http://www.example.test/a") { Owner = ownerId, Priority = 1 },
				new Request("http://www.example.test/b") { Owner = ownerId, Priority = 1 }
			});
			await scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/b") { Owner = ownerId, Priority = 0 } });

			var dequeued = (await scheduler.DequeueAsync(3)).ToArray();

			Assert.Equal(2, dequeued.Length);
			Assert.Equal("http://www.example.test/b", dequeued[0].RequestUri.AbsoluteUri.TrimEnd('/'));
			Assert.Equal(0, dequeued[0].Priority);
			Assert.Equal("http://www.example.test/a", dequeued[1].RequestUri.AbsoluteUri.TrimEnd('/'));
			Assert.Equal(0, await scheduler.GetTotalAsync());
			Assert.True(scheduler.IsEmpty());
		}

		[Fact]
		public void StableHash_ExcludesPriorityTimestampRetryAndAttemptMetadata()
		{
			var request = new Request("http://www.example.test/resource") { Owner = "owner", Priority = 1, Timestamp = 1, RequestedTimes = 2, AttemptId = Guid.NewGuid(), CorrelationId = Guid.NewGuid() };
			_hashAlgorithm.ComputeHash(request);
			var expected = request.Hash;
			request.Priority = 0;
			request.Timestamp = 2;
			request.RequestedTimes++;
			request.AttemptId = Guid.NewGuid();
			_hashAlgorithm.ComputeHash(request);
			Assert.Equal(expected, request.Hash);
		}

		[Fact]
		public async Task ExplicitRetry_ReopensClaimedVersionOnce_AndOrdinaryDuplicatesRemainIgnored()
		{
			var ownerId = Guid.NewGuid().ToString("N");
			var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(ownerId);
			await scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/retry") { Owner = ownerId, Priority = 1 } });
			var claimed = (await scheduler.DequeueAsync()).Single();

			Assert.Equal(1, await ((IScheduler)scheduler).EnqueueContinuationAsync(new[] { claimed }));
			Assert.Equal(0, await ((IScheduler)scheduler).EnqueueContinuationAsync(new[] { claimed }));
			var retried = (await scheduler.DequeueAsync()).Single();
			Assert.Equal(0, await scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/retry") { Owner = ownerId, Priority = 0 } }));
			Assert.Equal(claimed.Hash, retried.Hash);
		}

		[Fact]
		public async Task PromotionAndClaimRace_ProducesExactlyOneClaimAtEitherValidPriority()
		{
			const string owner = "promotion-claim-race";
			var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			await scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/race") { Owner = owner, Priority = 1 } });

			Task<int> promote = scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/race") { Owner = owner, Priority = 0 } });
			Task<IEnumerable<Request>> claim = scheduler.DequeueAsync();
			await Task.WhenAll(promote, claim);

			var claimed = (await claim).ToArray();
			Assert.Single(claimed);
			Assert.Contains(claimed[0].Priority, new[] { 0, 1 });
			Assert.Empty(await scheduler.DequeueAsync());
			Assert.Equal(0, await scheduler.EnqueueAsync(new[] { new Request("http://www.example.test/race") { Owner = owner, Priority = 0 } }));
		}

		[Fact]
		public async Task PromotionBeforeClaim_IsForcedToClaimThePromotedVersionExactlyOnce()
		{
			const string owner = "promotion-before-claim";
			var remover = new PriorityHashSetDuplicateRemover();
			await remover.InitializeAsync(owner);
			var regular = CreatePriorityRequest(owner, 1);
			var bulk = CreatePriorityRequest(owner, 0);
			_hashAlgorithm.ComputeHash(regular);
			_hashAlgorithm.ComputeHash(bulk);
			Assert.True(remover.TryAdmit(regular, _ => { }));
			var promotionEntered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			var releasePromotion = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);

			Task<bool> promotion = Task.Run(() => remover.TryAdmit(bulk, _ =>
			{
				promotionEntered.TrySetResult(null);
				releasePromotion.Task.GetAwaiter().GetResult();
			}));
			await promotionEntered.Task;
			Task<bool> claim = Task.Run(() => remover.TryClaim(regular));
			releasePromotion.TrySetResult(null);
			await Task.WhenAll(promotion, claim);

			Assert.True(await promotion);
			Assert.False(await claim);
			Assert.True(remover.TryClaim(bulk));
			Assert.False(remover.TryClaim(bulk));
		}

		[Fact]
		public async Task ClaimBeforePromotion_IsForcedToRetainRegularVersionAndRejectBulk()
		{
			const string owner = "claim-before-promotion";
			var remover = new PriorityHashSetDuplicateRemover();
			await remover.InitializeAsync(owner);
			var regular = CreatePriorityRequest(owner, 1);
			var bulk = CreatePriorityRequest(owner, 0);
			_hashAlgorithm.ComputeHash(regular);
			_hashAlgorithm.ComputeHash(bulk);
			Assert.True(remover.TryAdmit(regular, _ => { }));
			var claimCompleted = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			var releasePromotion = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);

			Task<bool> claim = Task.Run(() =>
			{
				var claimed = remover.TryClaim(regular);
				claimCompleted.TrySetResult(null);
				return claimed;
			});
			await claimCompleted.Task;
			Task<bool> promotion = Task.Run(async () =>
			{
				await releasePromotion.Task;
				return remover.TryAdmit(bulk, _ => throw new InvalidOperationException("Claimed work must not be promoted."));
			});
			releasePromotion.TrySetResult(null);
			await Task.WhenAll(claim, promotion);

			Assert.True(await claim);
			Assert.False(await promotion);
		}

		[Fact]
		public async Task ListAdmissionAndDequeue_InterleaveWithoutLosingThePhysicalRequest()
		{
			const string owner = "list-admission-dequeue";
			var duplicateRemover = new GatedDuplicateRemover();
			var scheduler = new QueueDistinctBfsScheduler(duplicateRemover, _hashAlgorithm);
			await scheduler.InitializeAsync(owner);
			Task<int> admission = scheduler.EnqueueAsync([new Request("https://example.test/interleaved") { Owner = owner }]);
			await duplicateRemover.Entered.Task;
			var dequeueStarted = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			Task<IEnumerable<Request>> dequeue = Task.Run(async () =>
			{
				dequeueStarted.TrySetResult(null);
				return await scheduler.DequeueAsync();
			});
			await dequeueStarted.Task;
			duplicateRemover.Release.TrySetResult(null);
			await Task.WhenAll(admission, dequeue);

			var claimed = (await dequeue).ToArray();
			var remaining = (await scheduler.DequeueAsync()).ToArray();
			Assert.Equal(1, claimed.Length + remaining.Length);
			Assert.Single(claimed.Concat(remaining));
		}

		private static Request CreatePriorityRequest(string owner, int priority) =>
			new("https://example.test/forced-priority") { Owner = owner, Priority = priority };

		private static IEnumerable<IScheduler> CreateBuiltInSchedulers()
		{
			yield return new QueueBfsScheduler(_hashAlgorithm);
			yield return new QueueDfsScheduler(_hashAlgorithm);
			yield return new QueueDistinctBfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			yield return new QueueDistinctDfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			yield return new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), _hashAlgorithm);
		}

		private static IEnumerable<Request> CancelBeforeSecondItem(Request first, Request second, CancellationTokenSource cancellation)
		{
			yield return first;
			cancellation.Cancel();
			yield return second;
		}

		private static Request[] CreateOrderedRequests(string owner) => Enumerable.Range(0, 5)
			.Select(index => new Request($"http://www.example.test/ordered/{index}") { Owner = owner })
			.ToArray();

		private static int PhysicalRequestCount(PriorityQueueDistinctBfsScheduler scheduler)
		{
			var queue = typeof(PriorityQueueDistinctBfsScheduler).GetField("_requests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(scheduler);
			return ((System.Collections.IEnumerable)queue!).Cast<object>().Count();
		}

		[Fact(DisplayName = "ParallelEnqueueAndDequeueQueueBfs")]
		public async Task ParallelEnqueueAndDequeueQueueBfs()
		{
			var scheduler = new QueueDistinctBfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			const string ownerId = "parallel-enqueue-and-dequeue-queue-bfs";
			await scheduler.InitializeAsync(ownerId);
			await Task.WhenAll(Enumerable.Range(0, 1000).Select(async i =>
			{
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.b.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request($"http://www.{i.ToString()}.com") {Owner = ownerId}});
			}));
			var dequeueTasks = Enumerable.Range(0, 1000)
				.Select(_ => scheduler.DequeueAsync())
				.ToArray();
			var dequeued = await Task.WhenAll(dequeueTasks);

			Assert.Equal(1000, dequeued.Sum(requests => requests.Count()));
			var remaining = await scheduler.DequeueAsync(10);
			Assert.Equal(2, remaining.Count());
		}

		[Fact(DisplayName = "ParallelEnqueueAndDequeueQueueBfsWithoutDistinct")]
		public async Task ParallelEnqueueAndDequeueQueueBfsWithoutDistinct()
		{
			const string ownerId = "parallel-enqueue-and-dequeue-queue-bfs-without-distinct";
			var scheduler = new QueueBfsScheduler(_hashAlgorithm);
			var concurrentlyEnqueued = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.concurrent-queue-bfs-{i}.com") { Owner = ownerId })
				.ToArray();
			await Task.WhenAll(concurrentlyEnqueued.Select(request => scheduler.EnqueueAsync(new[] { request })));
			Assert.Equal(1002, (await scheduler.DequeueAsync(1002)).Count());

			var requests = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.queue-bfs-{i}.com") { Owner = ownerId })
				.ToArray();

			await scheduler.EnqueueAsync(requests);
			var dequeued = await Task.WhenAll(Enumerable.Range(0, 1000).Select(_ => scheduler.DequeueAsync()));

			Assert.Equal(1000, dequeued.Sum(batch => batch.Count()));
			var remaining = (await scheduler.DequeueAsync(10)).ToArray();
			Assert.Equal(new[] { requests[1000].RequestUri, requests[1001].RequestUri }, remaining.Select(request => request.RequestUri));
		}

		[Fact(DisplayName = "ParallelEnqueueAndDequeueQueueDistinctDfs")]
		public async Task ParallelEnqueueAndDequeueQueueDistinctDfs()
		{
			const string ownerId = "parallel-enqueue-and-dequeue-queue-distinct-dfs";
			var scheduler = new QueueDistinctDfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			var concurrentlyEnqueued = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.concurrent-queue-distinct-dfs-{i}.com") { Owner = ownerId })
				.ToArray();
			var requests = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.queue-distinct-dfs-{i}.com") { Owner = ownerId })
				.ToArray();
			await scheduler.InitializeAsync(ownerId);
			await Task.WhenAll(concurrentlyEnqueued.Select(request => scheduler.EnqueueAsync(new[] { request })));
			Assert.Equal(1002, (await scheduler.DequeueAsync(1002)).Count());

			await scheduler.EnqueueAsync(requests);
			var dequeued = await Task.WhenAll(Enumerable.Range(0, 1000).Select(_ => scheduler.DequeueAsync()));

			Assert.Equal(1000, dequeued.Sum(batch => batch.Count()));
			var remaining = (await scheduler.DequeueAsync(10)).ToArray();
			Assert.Equal(new[] { requests[1].RequestUri, requests[0].RequestUri }, remaining.Select(request => request.RequestUri));
		}

		[Fact(DisplayName = "ParallelEnqueueAndDequeueQueueDfsWithoutDistinct")]
		public async Task ParallelEnqueueAndDequeueQueueDfsWithoutDistinct()
		{
			const string ownerId = "parallel-enqueue-and-dequeue-queue-dfs-without-distinct";
			var scheduler = new QueueDfsScheduler(_hashAlgorithm);
			var concurrentlyEnqueued = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.concurrent-queue-dfs-{i}.com") { Owner = ownerId })
				.ToArray();
			await Task.WhenAll(concurrentlyEnqueued.Select(request => scheduler.EnqueueAsync(new[] { request })));
			Assert.Equal(1002, (await scheduler.DequeueAsync(1002)).Count());

			var requests = Enumerable.Range(0, 1002)
				.Select(i => new Request($"http://www.queue-dfs-{i}.com") { Owner = ownerId })
				.ToArray();

			await scheduler.EnqueueAsync(requests);
			var dequeued = await Task.WhenAll(Enumerable.Range(0, 1000).Select(_ => scheduler.DequeueAsync()));

			Assert.Equal(1000, dequeued.Sum(batch => batch.Count()));
			var remaining = (await scheduler.DequeueAsync(10)).ToArray();
			Assert.Equal(new[] { requests[1].RequestUri, requests[0].RequestUri }, remaining.Select(request => request.RequestUri));
		}

		[Fact(DisplayName = "EnqueueAndDequeueQueueBfs")]
		public async Task EnqueueAndDequeueQueueBfs()
		{
			var ownerId = Guid.NewGuid().ToString("N");
			var scheduler = new QueueDistinctBfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(ownerId);
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.b.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});

			var request = (await scheduler.DequeueAsync()).First();
			Assert.Equal("http://www.a.com/", request.RequestUri.ToString());
			Assert.Equal(2, await scheduler.GetTotalAsync());
		}

		[Fact(DisplayName = "EnqueueAndDequeueQueueDfs")]
		public async Task EnqueueAndDequeueQueueDfs()
		{
			var ownerId = Guid.NewGuid().ToString("N");
			var scheduler = new QueueDistinctDfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(ownerId);
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
			await scheduler.EnqueueAsync(new[] {new Request("http://www.b.com") {Owner = ownerId}});

			var request = (await scheduler.DequeueAsync()).First();
			Assert.Equal("http://www.b.com/", request.RequestUri.ToString());
			Assert.Equal(2, await scheduler.GetTotalAsync());
		}

		[Fact(DisplayName = "ParallelEnqueueAndDequeueQueueDfs")]
		public async Task ParallelEnqueueAndDequeueQueueDfs()
		{
			var ownerId = Guid.NewGuid().ToString("N");
			var scheduler = new QueueDistinctDfsScheduler(new HashSetDuplicateRemover(), _hashAlgorithm);
			await scheduler.InitializeAsync(ownerId);

			await Task.WhenAll(Enumerable.Range(0, 1000).Select(async i =>
			{
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.a.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request("http://www.b.com") {Owner = ownerId}});
				await scheduler.EnqueueAsync(new[] {new Request($"http://www.{i.ToString()}.com") {Owner = ownerId}});
			}));
			var dequeueTasks = Enumerable.Range(0, 1000).Select(_ => scheduler.DequeueAsync()).ToArray();
			var dequeued = await Task.WhenAll(dequeueTasks);

			Assert.Equal(1000, dequeued.Sum(batch => batch.Count()));
			Assert.Equal(1002, await scheduler.GetTotalAsync());
			Assert.Equal(2, (await scheduler.DequeueAsync(10)).Count());
		}
		private sealed class GatedDuplicateRemover : IDuplicateRemover
		{
			public TaskCompletionSource<object> Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public async Task<bool> IsDuplicateAsync(Request request) { Entered.TrySetResult(null); await Release.Task; return false; }
			public Task InitializeAsync(string spiderId) => Task.CompletedTask;
			public Task<long> GetTotalAsync() => Task.FromResult(0L);
			public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
			public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
			public void Dispose() { }
		}

		private sealed class YieldingScheduler : SchedulerBase
		{
			public TaskCompletionSource<object> Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Disposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public YieldingScheduler(IRequestHasher hasher) : base(new FakeDuplicateRemover(), hasher) { }
			protected override IEnumerable<Request> Items => [];
			protected override Task PushWhenNoDuplicate(Request request) => Task.CompletedTask;
			protected override async Task<IEnumerable<Request>> ImplDequeueAsync(int count = 1)
			{
				Entered.TrySetResult(null);
				await Release.Task;
				return [];
			}
			protected override void DisposeItems() => Disposed.TrySetResult(null);
		}

		private sealed class GatedPriorityScheduler : PriorityQueueDistinctBfsScheduler
		{
			public TaskCompletionSource<object> Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public GatedPriorityScheduler(IRequestHasher hasher) : base(new PriorityHashSetDuplicateRemover(), hasher) { }
			protected override async Task<int> EnqueueAsyncCore(IEnumerable<Request> requests, bool checkDuplication)
			{
				Entered.TrySetResult(null);
				await Release.Task;
				return await base.EnqueueAsyncCore(requests, checkDuplication);
			}
		}

		private sealed class YieldingPushScheduler : SchedulerBase
		{
			private readonly List<Request> _items = [];
			public TaskCompletionSource<object> Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public TaskCompletionSource<object> Disposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
			public YieldingPushScheduler(IRequestHasher hasher) : base(new FakeDuplicateRemover(), hasher) { }
			protected override IEnumerable<Request> Items => _items;
			protected override async Task PushWhenNoDuplicate(Request request)
			{
				Entered.TrySetResult(null);
				await Release.Task;
				_items.Add(request);
			}
			protected override Task<IEnumerable<Request>> ImplDequeueAsync(int count = 1) => Task.FromResult<IEnumerable<Request>>([]);
			protected override void DisposeItems() { _items.Clear(); Disposed.TrySetResult(null); }
		}
	}
}
