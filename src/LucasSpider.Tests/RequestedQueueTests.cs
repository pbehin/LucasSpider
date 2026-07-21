using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace LucasSpider.Tests
{
	public class RequestedQueueTests
	{
		[Fact]
		public void ExactAttemptDequeue_DoesNotRemoveAnotherSameHashAttempt()
		{
			using var queue = new RequestedQueue();
			var hasher = new RequestHasher(new MurmurHashAlgorithmService());
			var first = new Request("http://www.example.test/same") { Timeout = 2000, AttemptId = Guid.NewGuid() };
			var second = new Request("http://www.example.test/same") { Timeout = 2000, AttemptId = Guid.NewGuid() };
			hasher.ComputeHash(first); hasher.ComputeHash(second);
			Assert.True(queue.Enqueue(first));
			Assert.True(queue.Enqueue(second));
			Assert.Same(first, queue.Dequeue(first.AttemptId, first.Hash));
			Assert.Equal(1, queue.Count);
			Assert.Same(second, queue.Dequeue(second.AttemptId, second.Hash));
		}
		[Fact]
		public void Enqueue()
		{
			var queue = new RequestedQueue();
			var request = new Request("http://www.baidu.com") {Timeout = 2000};
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());
			requestHasher.ComputeHash(request);
			queue.Enqueue(request);
			Assert.Equal(1, queue.Count);
			queue.Enqueue(request);
			Assert.Equal(1, queue.Count);
			var request2 = new Request("http://www.baidu.com/2") {Timeout = 2000};
			requestHasher.ComputeHash(request2);
			queue.Enqueue(request2);
			Assert.Equal(2, queue.Count);
		}

		[Fact]
		public void DequeueTimeout()
		{
			using var queue = new RequestedQueue();
			var request = new Request("http://www.baidu.com") {Timeout = 2000};
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());
			requestHasher.ComputeHash(request);
			queue.Enqueue(request);
			Assert.Equal(1, queue.Count);
			object activeAttempt = GetActiveAttempt(queue, request.AttemptId);
			Expire(queue, activeAttempt);
			Assert.Null(queue.Dequeue(request.Hash));
			var timeoutRequests = queue.GetAllTimeoutList();
			Assert.Single(timeoutRequests);
			Assert.Equal(request.Hash, timeoutRequests[0].Hash);
		}

		[Fact]
		public void Dequeue()
		{
			var queue = new RequestedQueue();
			var request = new Request("http://www.baidu.com") {Timeout = 2000};
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());
			requestHasher.ComputeHash(request);
			queue.Enqueue(request);
			Assert.Equal(1, queue.Count);
			var request2 = queue.Dequeue(request.Hash);
			Assert.NotNull(request2);
			Assert.Equal(request, request2);
			Assert.Equal(request.Hash, request2.Hash);
		}

		[Fact]
		public void ParallelEnqueue()
		{
			var queue = new RequestedQueue();
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());
			Parallel.For(1, 10000, new ParallelOptions(), (i) =>
			{
				var request = new Request($"http://www.baidu.com/{i}") {Timeout = 2000};
				requestHasher.ComputeHash(request);
				queue.Enqueue(request);
			});
		}

		[Fact]
		public void ParallelDequeue()
		{
			var queue = new RequestedQueue();
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());
			var hashes = new List<string>();
			for (var i = 0; i < 10000; ++i)
			{
				var request = new Request($"http://www.baidu.com/{i}") {Timeout = 30000};
				requestHasher.ComputeHash(request);
				hashes.Add(request.Hash);
				queue.Enqueue(request);
			}

			Parallel.ForEach(hashes, new ParallelOptions(), (hash) =>
			{
				var request = queue.Dequeue(hash);
				Assert.NotNull(request);
			});
		}

		/// <summary>
		/// CRITICAL BUG TEST: When a request is dequeued (response received) and then
		/// a NEW request with the SAME hash is enqueued, the old timer should NOT
		/// affect the new request.
		///
		/// Scenario:
		/// 1. Request A (hash X) enqueued - timer starts for 2s
		/// 2. Response for A received at T=1s - A dequeued successfully
		/// 3. Request B (same hash X) enqueued - new entry in dict
		/// 4. Timer for A fires at T=2s - should NOT remove B from dict!
		///
		/// This test will FAIL with current implementation and PASS after fix.
		/// </summary>
		[Fact]
		public void SameHashReuse_StaleDeadlineCannotRemoveNewAttempt()
		{
			using var queue = new RequestedQueue();
			var requestHasher = new RequestHasher(new MurmurHashAlgorithmService());

			var requestA = new Request("http://www.example.com/page") { Timeout = 2000, AttemptId = Guid.NewGuid() };
			requestHasher.ComputeHash(requestA);

			Assert.True(queue.Enqueue(requestA));
			Assert.Equal(1, queue.Count);
			object staleDeadlineOwner = GetActiveAttempt(queue, requestA.AttemptId);

			Assert.Same(requestA, queue.Dequeue(requestA.AttemptId, requestA.Hash));
			Assert.Equal(0, queue.Count);

			var requestB = new Request("http://www.example.com/page") { Timeout = 2000, AttemptId = Guid.NewGuid() };
			requestHasher.ComputeHash(requestB);
			Assert.Equal(requestA.Hash, requestB.Hash);
			Assert.True(queue.Enqueue(requestB));
			Assert.Equal(1, queue.Count);

			// Execute A's captured deadline ownership directly. This avoids a wall-clock race while
			// exercising the same exact-entry removal used by TimeoutTask.
			Expire(queue, staleDeadlineOwner);

			Assert.Equal(1, queue.Count);
			Assert.Same(requestB, queue.Dequeue(requestB.AttemptId, requestB.Hash));
			Assert.Empty(queue.GetAllTimeoutList());
		}

		[Fact]
		public void ResponseWinningAtDeadline_SuppressesLateTimeoutAndEmitsLifecycleDiagnostic()
		{
			var logger = new Mock<ILogger<Spider>>();
			using var queue = new RequestedQueue(logger.Object, TimeSpan.FromMilliseconds(25));
			var request = new Request("https://example.test/response-wins") { Timeout = 2000, AttemptId = Guid.NewGuid(), Hash = "response-wins" };
			Assert.True(queue.Enqueue(request));
			object activeAttempt = GetActiveAttempt(queue, request.AttemptId);

			Assert.Same(request, queue.Dequeue(request.AttemptId, request.Hash));
			Expire(queue, activeAttempt);

			Assert.Empty(queue.GetAllTimeoutList());
			VerifyLifecycleLog(logger, "ignored late QueueDeadline completion", request.AttemptId);
		}

		[Fact]
		public void DeadlineWinningAtDeadline_SuppressesLateResponseAndQueuesExactlyOneTimeout()
		{
			var logger = new Mock<ILogger<Spider>>();
			using var queue = new RequestedQueue(logger.Object, TimeSpan.FromMilliseconds(25));
			var request = new Request("https://example.test/deadline-wins") { Timeout = 2000, AttemptId = Guid.NewGuid(), Hash = "deadline-wins" };
			Assert.True(queue.Enqueue(request));
			object activeAttempt = GetActiveAttempt(queue, request.AttemptId);

			Expire(queue, activeAttempt);
			Assert.Null(queue.Dequeue(request.AttemptId, request.Hash));

			Assert.Equal([request], queue.GetAllTimeoutList());
			Assert.Empty(queue.GetAllTimeoutList());
			VerifyLifecycleLog(logger, "ignored late Response completion", request.AttemptId);
		}

		[Fact]
		public void Clone_PreservesTheSingleMonotonicAttemptDeadline()
		{
			var request = new Request("https://example.test/deadline")
			{
				AttemptId = Guid.NewGuid(),
				AttemptStartedTimestamp = 123_456,
				AttemptDeadlineTimestamp = 987_654,
				Timeout = 15_000
			};

			Request clone = Assert.IsType<Request>(request.Clone());

			Assert.Equal(request.AttemptId, clone.AttemptId);
			Assert.Equal(request.AttemptStartedTimestamp, clone.AttemptStartedTimestamp);
			Assert.Equal(request.AttemptDeadlineTimestamp, clone.AttemptDeadlineTimestamp);
		}

		[Fact]
		public async Task TimeoutDrain_RetainsCompletionPublishedWhileDrainIsGated()
		{
			using var queue = new RequestedQueue();
			var hasher = new RequestHasher(new MurmurHashAlgorithmService());
			var first = new Request("https://example.test/first") { Timeout = 2000 };
			var second = new Request("https://example.test/second") { Timeout = 2000 };
			hasher.ComputeHash(first); hasher.ComputeHash(second);
			Assert.True(queue.Enqueue(first)); Assert.True(queue.Enqueue(second));
			Expire(queue, GetActiveAttempt(queue, first.AttemptId));

			var entered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			var release = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			queue.BeforeTimeoutDrainContinue = () => { entered.TrySetResult(null); release.Task.GetAwaiter().GetResult(); };
			var drain = Task.Run(queue.GetAllTimeoutList);
			await entered.Task;
			Expire(queue, GetActiveAttempt(queue, second.AttemptId));
			release.TrySetResult(null);

			var drained = await drain;
			Assert.Equal(2, drained.Length);
			Assert.Empty(queue.GetAllTimeoutList());
		}

		[Fact]
		public async Task TerminalTombstones_ExpireAndStopRetainingLateResponsesAfterGrace()
		{
			using var queue = new RequestedQueue(null, TimeSpan.FromMilliseconds(10));
			var request = new Request("https://example.test/expiry") { Timeout = 2000, AttemptId = Guid.NewGuid(), Hash = "expiry" };
			Assert.True(queue.Enqueue(request));
			Assert.Same(request, queue.Dequeue(request.AttemptId, request.Hash));
			Assert.Equal(1, queue.TerminalRecordCount);
			// Production retention intentionally has a one-second lower bound, even when the injected grace is smaller.
			await Task.Delay(1100);
			Assert.Null(queue.Dequeue(request.AttemptId, request.Hash));
			Assert.Equal(0, queue.TerminalRecordCount);
		}

		[Fact]
		public void TerminalTombstones_ConcurrentTerminalization_TrimsFifoOverflowAndKeepsExactIds()
		{
			using var queue = new RequestedQueue(null, TimeSpan.FromMinutes(1));
			var requests = Enumerable.Range(0, 4_120).Select(i => new Request($"https://example.test/{i}")
			{
				Timeout = 2000, AttemptId = Guid.NewGuid(), Hash = $"terminal-{i}"
			}).ToArray();
			foreach (var request in requests) Assert.True(queue.Enqueue(request));
			Parallel.ForEach(requests, request => Assert.Same(request, queue.Dequeue(request.AttemptId, request.Hash)));
			Assert.InRange(queue.TerminalRecordCount, 1, 4096);
			Assert.Null(queue.Dequeue(requests[0].AttemptId, requests[0].Hash));
			Assert.Null(queue.Dequeue(requests[^1].AttemptId, requests[^1].Hash));
		}

		private static object GetActiveAttempt(RequestedQueue queue, Guid attemptId)
		{
			var dictionary = typeof(RequestedQueue).GetField("_dict", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(queue)
				?? throw new InvalidOperationException("RequestedQueue active-attempt storage was not found.");
			return dictionary.GetType().GetProperty("Item")?.GetValue(dictionary, new object[] { attemptId })
				?? throw new InvalidOperationException("RequestedQueue active attempt was not found.");
		}

		private static void Expire(RequestedQueue queue, object activeAttempt)
		{
			var timeout = typeof(RequestedQueue).GetMethod("Timeout", BindingFlags.Instance | BindingFlags.NonPublic)
				?? throw new InvalidOperationException("RequestedQueue timeout path was not found.");
			timeout.Invoke(queue, new[] { activeAttempt });
		}

		private static void VerifyLifecycleLog(Mock<ILogger<Spider>> logger, string message, Guid attemptId) =>
			logger.Verify(value => value.Log(
				LogLevel.Information,
				It.IsAny<EventId>(),
				It.Is<It.IsAnyType>((state, _) => state.ToString()!.Contains(message, StringComparison.Ordinal) && state.ToString()!.Contains(attemptId.ToString(), StringComparison.Ordinal)),
				It.IsAny<Exception>(),
				It.IsAny<Func<It.IsAnyType, Exception, string>>()), Times.Once);
	}
}

