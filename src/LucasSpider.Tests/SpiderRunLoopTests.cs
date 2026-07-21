using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using HWT;
using LucasSpider.DataFlow;
using LucasSpider.DataFlow.Parser;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.MessageQueue;
using LucasSpider.Scheduler;
using LucasSpider.Statistics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace LucasSpider.Tests;

public sealed class SpiderRunLoopTests
{
	[Fact]
	public async Task BatchRegistrationRejection_ReconcilesCurrentAndLaterClaimedRequests()
	{
		var fixture = CreateBatchFixture();
		fixture.RejectRegistration();
		await fixture.RunAsync();
		Assert.Equal(fixture.Requests, fixture.Scheduler.Continued);
		Assert.Equal(0, fixture.ActiveCount());
		Assert.Equal(0, fixture.InFlightCount());
	}

	[Fact]
	public async Task BatchRollbackOwnedBrokerFault_ReconcilesCurrentAndLaterClaimedRequests()
	{
		var fixture = CreateBatchFixture();
		fixture.MessageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()))
			.ThrowsAsync(new InvalidOperationException("broker unavailable"));
		await fixture.RunAsync();
		Assert.Equal(fixture.Requests, fixture.Scheduler.Continued);
		Assert.Equal(0, fixture.ActiveCount());
		Assert.Equal(0, fixture.InFlightCount());
	}

	[Theory]
	[InlineData("response")]
	[InlineData("deadline")]
	public async Task BatchCompletionOwnedBrokerFault_ReconcilesOnlyLaterClaimedRequest(string completionKind)
	{
		Assert.Contains(completionKind, new[] { "response", "deadline" });
		var fixture = CreateBatchFixture();
		var publishEntered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
		var failPublish = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
		fixture.MessageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>())).Returns(async () =>
		{
			publishEntered.TrySetResult(null);
			await failPublish.Task;
			throw new InvalidOperationException("broker unavailable");
		});
		Task run = fixture.RunAsync();
		await publishEntered.Task;
		Assert.Same(fixture.Requests[0], fixture.DequeueActiveAttempt()); // response/deadline wins exact attempt ownership
		fixture.ReleaseInFlight();
		failPublish.TrySetResult(null);
		await run;

		Assert.Equal(new[] { fixture.Requests[1] }, fixture.Scheduler.Continued);
		Assert.Equal(0, fixture.ActiveCount());
		Assert.Equal(0, fixture.InFlightCount());
	}

	[Fact]
	public async Task EmptySchedulerWithInFlightWork_DoesNotRaiseEmptyOrAdvanceGrace_UntilWorkCompletes()
	{
		using var cancellation = new CancellationTokenSource();
		var scheduler = new EmptyScheduler();
		var spider = CreateSpider(scheduler, cancellation);
		scheduler.Spider = spider;
		spider.WaitForInFlightOverride = _ =>
		{
			spider.InFlightWaitEntered.TrySetResult(null);
			return spider.WaitForInFlightRelease.Task;
		};

		Task run = spider.RunForTestAsync(cancellation.Token);
		await spider.InFlightWaitEntered.Task;
		Assert.Equal(0, spider.EmptyEventCount);

		spider.SetInFlightCount(0);
		spider.WaitForInFlightRelease.TrySetResult(null);
		await spider.EmptyEventRaised.Task;
		cancellation.Cancel();
		try
		{
			await run;
		}
		catch (OperationCanceledException)
		{
			// Cancellation may be observed either by the loop guard or by the pending delay.
		}

		Assert.Equal(1, spider.EmptyEventCount);
	}

	[Fact]
	public async Task SpeedReductionDelay_UsesStoppingToken()
	{
		MethodInfo method = typeof(Spider).GetMethod("WaitForSpeedReductionAsync", BindingFlags.Static | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing speed-reduction wait.");
		using var cancellation = new CancellationTokenSource();
		cancellation.Cancel();

		Task wait = Assert.IsAssignableFrom<Task>(method.Invoke(null, [TimeSpan.Zero, cancellation.Token]));

		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
	}

	[Fact]
	public async Task SpeedChange_SourceCompatibleDistinctScheduler_TerminalizesEveryRejectedClaimExactlyOnce()
	{
		const string owner = "speed-change-compatible";
		var requests = new[]
		{
			new Request("https://example.test/speed/current") { Owner = owner, Hash = "speed-current" },
			new Request("https://example.test/speed/later") { Owner = owner, Hash = "speed-later" }
		};
		var scheduler = new SourceCompatibleDistinctScheduler(requests);
		var messageQueue = new Mock<IMessageQueue>();
		messageQueue.SetupGet(value => value.IsDistributed).Returns(false);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, messageQueue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new SpeedChangeSpider(services, owner);

		await spider.RunForTestAsync();

		Assert.Equal(requests, scheduler.Failed);
		Assert.Equal(requests, scheduler.OrdinaryReadmissionAttempts);
		statistics.Verify(value => value.IncreaseFailureAsync(owner), Times.Exactly(requests.Length));
		messageQueue.Verify(value => value.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()), Times.Never);
	}

	[Fact]
	public async Task SpeedChange_SourceCompatibleScheduler_ThrowingFallbackEnqueue_TerminalizesEveryClaimAndContinues()
	{
		const string owner = "speed-change-throwing-enqueue";
		var requests = new[]
		{
			new Request("https://example.test/speed/throw-enqueue/current") { Owner = owner, Hash = "throw-enqueue-current" },
			new Request("https://example.test/speed/throw-enqueue/later") { Owner = owner, Hash = "throw-enqueue-later" }
		};
		var scheduler = new SourceCompatibleDistinctScheduler(requests) { EnqueueFailuresRemaining = 1 };
		var messageQueue = new Mock<IMessageQueue>(); messageQueue.SetupGet(value => value.IsDistributed).Returns(false);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, messageQueue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));

		await new SpeedChangeSpider(services, owner).RunForTestAsync();

		Assert.Equal(requests, scheduler.Failed);
		statistics.Verify(value => value.IncreaseFailureAsync(owner), Times.Exactly(requests.Length));
	}

	[Fact]
	public async Task SpeedChange_SourceCompatibleScheduler_ThrowingFail_TerminalizesEveryClaimAndContinues()
	{
		const string owner = "speed-change-throwing-fail";
		var requests = new[]
		{
			new Request("https://example.test/speed/throw-fail/current") { Owner = owner, Hash = "throw-fail-current" },
			new Request("https://example.test/speed/throw-fail/later") { Owner = owner, Hash = "throw-fail-later" }
		};
		var scheduler = new SourceCompatibleDistinctScheduler(requests) { ThrowOnFail = true };
		var messageQueue = new Mock<IMessageQueue>(); messageQueue.SetupGet(value => value.IsDistributed).Returns(false);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, messageQueue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));

		await new SpeedChangeSpider(services, owner).RunForTestAsync();

		Assert.Equal(requests.Length, scheduler.FailAttempts);
		statistics.Verify(value => value.IncreaseFailureAsync(owner), Times.Exactly(requests.Length));
	}

	[Fact]
	public async Task RevocationDuringBackoff_SecondValidationResetsClaimAndPermitsReplacementGeneration()
	{
		const string owner = "backoff-revocation";
		using var cancellation = new CancellationTokenSource();
		var tokenOne = new Request("https://example.test/probe") { Owner = owner, Hash = "probe", HostProbeToken = Guid.NewGuid() };
		var scheduler = new BackoffRevocationScheduler(tokenOne);
		var messageQueue = new Mock<IMessageQueue>(); messageQueue.SetupGet(value => value.IsDistributed).Returns(false);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, messageQueue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new BackoffRevocationSpider(services, owner);

		Task run = spider.RunForTestAsync(cancellation.Token);
		await scheduler.ResetObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));
		cancellation.Cancel();
		try { await run; } catch (OperationCanceledException) { }

		var tokenTwo = new Request("https://example.test/probe") { Owner = owner, Hash = "probe", HostProbeToken = Guid.NewGuid() };
		Assert.Equal(1, await scheduler.EnqueueAsync([tokenTwo]));
		Assert.Equal(tokenTwo.HostProbeToken, Assert.Single(await scheduler.DequeueAsync()).HostProbeToken);
		messageQueue.Verify(value => value.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()), Times.Never);
	}

	private static RunLoopSpider CreateSpider(EmptyScheduler scheduler, CancellationTokenSource cancellation)
	{
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(true);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(
			Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(),
			new HostBuilderContext(new Dictionary<object, object>()));
		return new RunLoopSpider(services, cancellation);
	}

	private static BatchFixture CreateBatchFixture()
	{
		var requests = new[]
		{
			new Request("https://example.test/batch/current") { Hash = "batch-current", Timeout = 15_000 },
			new Request("https://example.test/batch/later") { Hash = "batch-later", Timeout = 15_000 }
		};
		var scheduler = new BatchScheduler(requests);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.ExitAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		return new BatchFixture(new BatchSpider(services), scheduler, queue, requests);
	}

	private sealed class RunLoopSpider : Spider
	{
		private static readonly FieldInfo InFlightCountField = typeof(Spider).GetField("_inFlightCount", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing in-flight counter.");
		private static readonly MethodInfo RunAsync = typeof(Spider).GetMethod("RunAsync", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing run loop.");
		public RunLoopSpider(DependenceServices services, CancellationTokenSource cancellation)
			: base(Microsoft.Extensions.Options.Options.Create(new SpiderOptions { EmptySleepTime = 1 }), services, NullLogger<Spider>.Instance, NullLogger<HashedWheelTimer>.Instance)
		{
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)
				?.SetValue(this, new SpiderId("run-loop", "run-loop"));
			OnSchedulerEmpty += () =>
			{
				EmptyEventCount++;
				EmptyEventRaised.TrySetResult(null);
			};
		}

		public int EmptyEventCount { get; private set; }
		public TaskCompletionSource<object> InFlightWaitEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
		public TaskCompletionSource<object> WaitForInFlightRelease { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
		public TaskCompletionSource<object> EmptyEventRaised { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

		public Task RunForTestAsync(CancellationToken stoppingToken) => Assert.IsAssignableFrom<Task>(RunAsync.Invoke(this, [stoppingToken]));
		public void SetInFlightCount(long value) => InFlightCountField.SetValue(this, value);
		protected override Task InitializeAsync(CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class EmptyScheduler : IScheduler
	{
		private int _dequeueCount;
		public RunLoopSpider Spider { get; set; }
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1)
		{
			if (Interlocked.Increment(ref _dequeueCount) == 1) Spider.SetInFlightCount(1);
			return Task.FromResult<IEnumerable<Request>>(Array.Empty<Request>());
		}
		public bool IsEmpty() => true;
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<int> EnqueueAsync(IEnumerable<Request> requests) => Task.FromResult(0);
		public Task<long> GetTotalAsync() => Task.FromResult(0L);
		public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
		public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public Task FailAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}

	private sealed class BatchFixture
	{
		private static readonly FieldInfo RegisterActiveRequest = typeof(Spider).GetField("_registerActiveRequest", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing active-request registration seam.");
		private static readonly FieldInfo RequestedQueue = typeof(Spider).GetField("_requestedQueue", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing requested queue.");
		private static readonly FieldInfo InFlightCountField = typeof(Spider).GetField("_inFlightCount", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing in-flight count.");
		private static readonly MethodInfo Release = typeof(Spider).GetMethod("ReleaseInFlight", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing release method.");
		public BatchFixture(BatchSpider spider, BatchScheduler scheduler, Mock<IMessageQueue> messageQueue, Request[] requests)
		{ Spider = spider; Scheduler = scheduler; MessageQueue = messageQueue; Requests = requests; }
		public BatchSpider Spider { get; }
		public BatchScheduler Scheduler { get; }
		public Mock<IMessageQueue> MessageQueue { get; }
		public Request[] Requests { get; }
		public void RejectRegistration() => RegisterActiveRequest.SetValue(Spider, new Func<Request, bool>(_ => false));
		public Task RunAsync() => Spider.RunForTestAsync();
		public int ActiveCount() => Assert.IsType<RequestedQueue>(RequestedQueue.GetValue(Spider)).Count;
		public Request DequeueActiveAttempt() => Assert.IsType<RequestedQueue>(RequestedQueue.GetValue(Spider)).Dequeue(Requests[0].AttemptId, Requests[0].Hash);
		public long InFlightCount() => (long)InFlightCountField.GetValue(Spider);
		public void ReleaseInFlight() => Release.Invoke(Spider, null);
	}

	private sealed class BatchSpider : Spider
	{
		private static readonly MethodInfo RunAsyncMethod = typeof(Spider).GetMethod("RunAsync", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing run loop.");
		private readonly CancellationTokenSource _cancellation = new();
		public BatchSpider(DependenceServices services)
			: base(Microsoft.Extensions.Options.Options.Create(new SpiderOptions { Batch = 2, EmptySleepTime = 1 }), services, NullLogger<Spider>.Instance, NullLogger<HashedWheelTimer>.Instance)
		{
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(this, new SpiderId("batch", "batch"));
		}
		public Task RunForTestAsync() => Assert.IsAssignableFrom<Task>(RunAsyncMethod.Invoke(this, [_cancellation.Token]));
		protected override void CompleteRequestPublish(Request request, bool published) => _cancellation.Cancel();
		protected override Task InitializeAsync(CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class BatchScheduler : IScheduler, IContinuationScheduler
	{
		private readonly Queue<Request> _requests;
		public BatchScheduler(IEnumerable<Request> requests) => _requests = new Queue<Request>(requests);
		public List<Request> Continued { get; } = [];
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1)
		{
			var result = Enumerable.Range(0, Math.Min(count, _requests.Count)).Select(_ => _requests.Dequeue()).ToArray();
			return Task.FromResult<IEnumerable<Request>>(result);
		}
		public Task<int> EnqueueAsync(IEnumerable<Request> requests) => Task.FromResult(0);
		public Task<int> EnqueueContinuationAsync(IEnumerable<Request> requests) { var values = requests.ToArray(); Continued.AddRange(values); return Task.FromResult(values.Length); }
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<long> GetTotalAsync() => Task.FromResult((long)_requests.Count);
		public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
		public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public Task FailAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}

	private sealed class SpeedChangeSpider : Spider
	{
		private static readonly MethodInfo RunAsyncMethod = typeof(Spider).GetMethod("RunAsync", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing run loop.");
		private bool _changed;
		public SpeedChangeSpider(DependenceServices services, string owner)
			: base(Microsoft.Extensions.Options.Options.Create(new SpiderOptions { Batch = 2, EmptySleepTime = 0, Speed = 10 }),
				services, NullLogger<Spider>.Instance, NullLogger<HashedWheelTimer>.Instance)
		{
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(this, new SpiderId(owner, owner));
		}
		public Task RunForTestAsync() => Assert.IsAssignableFrom<Task>(RunAsyncMethod.Invoke(this, [CancellationToken.None]));
		protected override void WaitBeforePublishing(Request request)
		{
			if (_changed) return;
			_changed = true;
			Options.Speed = 20;
		}
		protected override Task InitializeAsync(CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class BackoffRevocationSpider : Spider
	{
		private static readonly MethodInfo RunAsyncMethod = typeof(Spider).GetMethod("RunAsync", BindingFlags.Instance | BindingFlags.NonPublic)
			?? throw new InvalidOperationException("Missing run loop.");
		private bool _valid = true;
		public BackoffRevocationSpider(DependenceServices services, string owner)
			: base(Microsoft.Extensions.Options.Options.Create(new SpiderOptions { Batch = 1, EmptySleepTime = 1, Speed = 10 }),
				services, NullLogger<Spider>.Instance, NullLogger<HashedWheelTimer>.Instance)
		{
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)?.SetValue(this, new SpiderId(owner, owner));
			IList<DataParser> parsers = Assert.IsAssignableFrom<IList<DataParser>>(typeof(Spider).GetField("_dataParsers", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(this));
			parsers.Add(new ValidatingParser(() => _valid));
		}
		public Task RunForTestAsync(CancellationToken cancellation) => Assert.IsAssignableFrom<Task>(RunAsyncMethod.Invoke(this, [cancellation]));
		protected override void WaitBeforePublishing(Request request) => _valid = false;
		protected override Task InitializeAsync(CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class ValidatingParser : DataParser
	{
		public ValidatingParser(Func<bool> isValid) => AddRequiredValidator(_ => isValid());
		protected override Task ParseAsync(DataFlowContext context) => Task.CompletedTask;
		public override Task InitializeAsync() => Task.CompletedTask;
	}

	private sealed class BackoffRevocationScheduler : IScheduler
	{
		private readonly Queue<Request> _pending;
		private readonly HashSet<string> _duplicateHashes = [];
		public BackoffRevocationScheduler(Request request) { _pending = new Queue<Request>([request]); _duplicateHashes.Add(request.Hash); }
		public TaskCompletionSource<object> ResetObserved { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1)
		{
			var values = Enumerable.Range(0, Math.Min(count, _pending.Count)).Select(_ => _pending.Dequeue()).ToArray();
			return Task.FromResult<IEnumerable<Request>>(values);
		}
		public Task<int> EnqueueAsync(IEnumerable<Request> requests)
		{
			int count = 0;
			foreach (Request request in requests)
				if (_duplicateHashes.Add(request.Hash)) { _pending.Enqueue(request); count++; }
			return Task.FromResult(count);
		}
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<long> GetTotalAsync() => Task.FromResult((long)_pending.Count);
		public Task ResetDuplicateCheckAsync() { _duplicateHashes.Clear(); return Task.CompletedTask; }
		public Task ResetDuplicateCheckForRequestAsync(Request request) { _duplicateHashes.Remove(request.Hash); ResetObserved.TrySetResult(null); return Task.CompletedTask; }
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public Task FailAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}

	private sealed class SourceCompatibleDistinctScheduler : IScheduler
	{
		private readonly Queue<Request> _pending;
		private readonly HashSet<string> _claimed = [];
		public SourceCompatibleDistinctScheduler(IEnumerable<Request> requests) => _pending = new Queue<Request>(requests);
		public List<Request> Failed { get; } = [];
		public List<Request> OrdinaryReadmissionAttempts { get; } = [];
		public int EnqueueFailuresRemaining { get; set; }
		public bool ThrowOnFail { get; set; }
		public int FailAttempts { get; private set; }
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1)
		{
			var result = Enumerable.Range(0, Math.Min(count, _pending.Count)).Select(_ => _pending.Dequeue()).ToArray();
			foreach (var request in result) _claimed.Add(request.Hash);
			return Task.FromResult<IEnumerable<Request>>(result);
		}
		public Task<int> EnqueueAsync(IEnumerable<Request> requests)
		{
			if (EnqueueFailuresRemaining > 0)
			{
				EnqueueFailuresRemaining--;
				throw new InvalidOperationException("fallback enqueue failed");
			}
			var values = requests.ToArray();
			OrdinaryReadmissionAttempts.AddRange(values);
			return Task.FromResult(values.Count(request => !_claimed.Contains(request.Hash)));
		}
		public Task FailAsync(Request request)
		{
			FailAttempts++;
			if (ThrowOnFail) throw new InvalidOperationException("failure closure failed");
			Failed.Add(request);
			return Task.CompletedTask;
		}
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<long> GetTotalAsync() => Task.FromResult((long)_pending.Count);
		public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
		public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}
}
