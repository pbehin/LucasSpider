using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Reflection;
using System.Threading.Tasks;
using LucasSpider.DataFlow;
using LucasSpider.Extensions;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.MessageQueue;
using LucasSpider.Scheduler;
using LucasSpider.Scheduler.Component;
using LucasSpider.Statistics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace LucasSpider.Tests;

public sealed class SpiderRetryTests
{
	private static readonly MethodInfo ContinueRetryMethod = typeof(Spider).GetMethod("ContinueRetryAsync", BindingFlags.Instance | BindingFlags.NonPublic)
		?? throw new InvalidOperationException("Spider retry continuation was not found.");
	private static readonly MethodInfo ReconcileBatchMethod = typeof(Spider).GetMethod("ReconcileUnpublishedBatchAsync", BindingFlags.Instance | BindingFlags.NonPublic)
		?? throw new InvalidOperationException("Spider batch reconciliation was not found.");

	[Fact]
	public async Task TransportFailure_RealPriorityScheduler_UsesExactContinuation()
	{
		var fixture = await PriorityFixture.CreateAsync();
		Assert.True(await fixture.ContinueAsync());
		Assert.Equal(1, fixture.Request.RequestedTimes);
		Assert.Single(await fixture.Scheduler.DequeueAsync());
	}

	[Fact]
	public async Task DeadlineFailure_RealPriorityScheduler_UsesExactContinuation()
	{
		var fixture = await PriorityFixture.CreateAsync();
		Assert.True(await fixture.ContinueAsync());
		Assert.Single(await fixture.Scheduler.DequeueAsync());
	}

	[Fact]
	public async Task TransportContinuationRejection_ObservesTimeoutAndTerminalizesExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 1, rejectContinuations: true);

		await fixture.DeliverTransportFailureAsync((HttpStatusCode)ExtraHttpStatusCode.Timeout, RequestFailureKind.Timeout);

		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(1, fixture.Spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		Assert.Equal(1, fixture.Scheduler.FailCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task DeadlineContinuationRejection_ObservesTimeoutAndTerminalizesExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 1, rejectContinuations: true);

		await fixture.DeliverDeadlineAsync();

		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(1, fixture.Spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		Assert.Equal(1, fixture.Scheduler.FailCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task DataFlowContinuationRejection_ObservesFailureAndTerminalizesExactlyOnce()
	{
		const string owner = "data-flow-continuation-rejection";
		var scheduler = new RecordingPriorityScheduler { RejectContinuations = true };
		await scheduler.InitializeAsync(owner);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { RetriedTimes = 1 });
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(spider, new SpiderId(owner, owner));
		var request = new Request("https://example.test/data-flow-continuation-rejection") { Owner = owner, Timeout = 15_000 };
		Assert.Equal(1, await scheduler.EnqueueAsync([request]));
		request = Assert.Single(await scheduler.DequeueAsync());
		var handle = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

		await Assert.IsAssignableFrom<Task>(handle.Invoke(spider, [request, new Response { StatusCode = HttpStatusCode.OK }, Array.Empty<byte>()]));

		Assert.Equal(1, spider.FailureFeedbackCount);
		Assert.Equal(0, spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, spider.RequestErrorCount);
		Assert.Equal(1, scheduler.FailCount);
		statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Theory]
	[InlineData("fail")]
	[InlineData("continuation")]
	public async Task TransportSchedulerException_TerminalizesExactlyOnce(string throwStage)
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 1);
		fixture.Scheduler.ThrowOnFail = throwStage == "fail";
		fixture.Scheduler.ThrowOnContinuation = throwStage == "continuation";

		await fixture.DeliverTransportFailureAsync();

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(0, fixture.Spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Theory]
	[InlineData("fail")]
	[InlineData("continuation")]
	public async Task DeadlineSchedulerException_TerminalizesExactlyOnce(string throwStage)
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 1);
		fixture.Scheduler.ThrowOnFail = throwStage == "fail";
		fixture.Scheduler.ThrowOnContinuation = throwStage == "continuation";

		await fixture.DeliverDeadlineAsync();

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(1, fixture.Spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Theory]
	[InlineData("fail")]
	[InlineData("continuation")]
	public async Task DataFlowSchedulerException_TerminalizesExactlyOnce(string throwStage)
	{
		const string owner = "data-flow-scheduler-exception";
		var scheduler = new RecordingPriorityScheduler
		{
			ThrowOnFail = throwStage == "fail",
			ThrowOnContinuation = throwStage == "continuation"
		};
		await scheduler.InitializeAsync(owner);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { RetriedTimes = 1 });
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(spider, new SpiderId(owner, owner));
		var request = new Request("https://example.test/data-flow-scheduler-exception") { Owner = owner, Timeout = 15_000 };
		Assert.Equal(1, await scheduler.EnqueueAsync([request]));
		request = Assert.Single(await scheduler.DequeueAsync());
		var handle = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

		await Assert.IsAssignableFrom<Task>(handle.Invoke(spider, [request, new Response { StatusCode = HttpStatusCode.OK }, Array.Empty<byte>()]));

		Assert.Equal(1, scheduler.FailCount);
		Assert.Equal(1, spider.FailureFeedbackCount);
		Assert.Equal(0, spider.LegacyTimeoutObservationCount);
		Assert.Equal(1, spider.RequestErrorCount);
		statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task DeadlineFailure_RealPriorityScheduler_WithCompletedReset_KeepsAdmittedSuccessor()
	{
		var fixture = await PriorityFixture.CreateAsync(allowDuplicatedCompletedRequests: true);
		var requestedQueue = Assert.IsType<RequestedQueue>(typeof(Spider).GetField("_requestedQueue", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(fixture.Spider));
		fixture.Request.AttemptId = Guid.NewGuid();
		Assert.True(requestedQueue.Enqueue(fixture.Request));
		var entries = typeof(RequestedQueue).GetField("_dict", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(requestedQueue);
		var entry = entries.GetType().GetProperty("Values")!.GetValue(entries).GetType().GetMethod("GetEnumerator")!.Invoke(entries.GetType().GetProperty("Values")!.GetValue(entries), null);
		Assert.NotNull(entry);
		var move = entry.GetType().GetMethod("MoveNext")!;
		Assert.True((bool)move.Invoke(entry, null)!);
		var active = entry.GetType().GetProperty("Current")!.GetValue(entry);
		typeof(RequestedQueue).GetMethod("Timeout", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(requestedQueue, [active]);
		var handle = typeof(Spider).GetMethod("HandleTimeoutRequestAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
		await Assert.IsAssignableFrom<Task<bool>>(handle.Invoke(fixture.Spider, null));
		Assert.Single(await fixture.Scheduler.DequeueAsync());
	}

	[Fact]
	public async Task TransportFailure_RealPriorityScheduler_WithCompletedReset_KeepsAdmittedSuccessor()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 1, allowDuplicatedCompletedRequests: true);

		await fixture.DeliverTransportFailureAsync();

		Assert.Equal(1, fixture.Request.RequestedTimes);
		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Single(await fixture.Scheduler.DequeueAsync());
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(0, fixture.Spider.RequestErrorCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Never);
	}

	[Fact]
	public async Task SuccessfulCompletion_WithCompletedReset_AllowsSameUrlNewGeneration()
	{
		const string owner = "successful-completion-reset";
		using var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), new RequestHasher(new MurmurHashAlgorithmService()));
		await scheduler.InitializeAsync(owner);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseSuccessAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		using var serviceProvider = new ServiceCollection().BuildServiceProvider();
		var services = new DependenceServices(serviceProvider, scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new SuccessfulSpider(services, new SpiderOptions { AllowDuplicatedCompletedRequests = true });
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(spider, new SpiderId(owner, owner));
		var first = new Request("https://example.test/success-reset") { Owner = owner, Agent = "first" };
		Assert.Equal(1, await scheduler.EnqueueAsync([first]));
		first = Assert.Single(await scheduler.DequeueAsync());
		var handle = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

		await Assert.IsAssignableFrom<Task>(handle.Invoke(spider, [first, new Response { StatusCode = HttpStatusCode.OK }, Array.Empty<byte>()]));
		var replacement = new Request("https://example.test/success-reset") { Agent = "replacement" };
		Assert.Equal(1, await spider.AddForTestAsync(replacement));

		var claimed = Assert.Single(await scheduler.DequeueAsync());
		Assert.Equal("replacement", claimed.Agent);
		Assert.True(claimed.SchedulerVersion > first.SchedulerVersion);
	}

	[Fact]
	public async Task TerminalTransportFailure_WithCompletedReset_AllowsSameUrlNewGeneration()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0, allowDuplicatedCompletedRequests: true);

		await fixture.DeliverTransportFailureAsync();
		var replacement = new Request(fixture.Request.RequestUri.AbsoluteUri) { Owner = fixture.Request.Owner, Agent = "terminal-replacement" };
		Assert.Equal(1, await fixture.Scheduler.EnqueueAsync([replacement]));

		var claimed = Assert.Single(await fixture.Scheduler.DequeueAsync());
		Assert.Equal("terminal-replacement", claimed.Agent);
		Assert.True(claimed.SchedulerVersion > fixture.Request.SchedulerVersion);
	}

	[Fact]
	public async Task FinalTransportFailure_RealPriorityScheduler_ClosesAndReportsExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0);

		await fixture.DeliverTransportFailureAsync();

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Empty(await fixture.Scheduler.DequeueAsync());
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task FinalTransportFailure_ThrowingSchedulerClose_StillReportsTerminalOutcomeExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0);
		fixture.Scheduler.ThrowOnFail = true;

		await fixture.DeliverTransportFailureAsync();

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task TransportSchedulerCancellation_PropagatesFromResponseHandling()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0);
		fixture.Scheduler.ThrowCancellationOnFail = true;

		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.DeliverTransportFailureAsync());
	}

	[Fact]
	public async Task FinalDeadlineFailure_RealPriorityScheduler_ClosesAndReportsExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0);
		fixture.TimeoutActiveRequest();

		var handle = typeof(Spider).GetMethod("HandleTimeoutRequestAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
		Assert.True(await Assert.IsAssignableFrom<Task<bool>>(handle.Invoke(fixture.Spider, null)));

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Empty(await fixture.Scheduler.DequeueAsync());
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task FinalDeadlineFailure_ThrowingSchedulerClose_StillReportsTerminalOutcomeExactlyOnce()
	{
		using var fixture = await TransportFixture.CreateAsync(retriedTimes: 0);
		fixture.Scheduler.ThrowOnFail = true;
		fixture.TimeoutActiveRequest();

		var handle = typeof(Spider).GetMethod("HandleTimeoutRequestAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
		Assert.True(await Assert.IsAssignableFrom<Task<bool>>(handle.Invoke(fixture.Spider, null)));

		Assert.Equal(1, fixture.Scheduler.FailCount);
		Assert.Equal(1, fixture.Spider.FailureFeedbackCount);
		Assert.Equal(1, fixture.Spider.RequestErrorCount);
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task UnpublishedClaimedBatch_RealPriorityScheduler_RequeuesEveryRequest()
	{
		const string owner = "unpublished-batch";
		using var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), new RequestHasher(new MurmurHashAlgorithmService()));
		await scheduler.InitializeAsync(owner);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var queue = new Mock<IMessageQueue>(); queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { AllowDuplicatedCompletedRequests = true });
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic).SetValue(spider, new SpiderId(owner, owner));
		await scheduler.EnqueueAsync([
			new Request("https://example.test/batch/one") { Owner = owner },
			new Request("https://example.test/batch/two") { Owner = owner }]);
		var claimed = (await scheduler.DequeueAsync(2)).ToArray();

		await Assert.IsAssignableFrom<Task>(ReconcileBatchMethod.Invoke(spider, [claimed]));

		Assert.Equal(2, (await scheduler.DequeueAsync(2)).Count());
		statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Never);
	}

	[Fact]
	public async Task RetryBudgetExhaustion_RecordsOneTerminalFailure()
	{
		var fixture = await PriorityFixture.CreateAsync();
		fixture.Request.RequestedTimes = fixture.RetriedTimes;
		Assert.False(await fixture.ContinueAsync());
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
		Assert.Empty(await fixture.Scheduler.DequeueAsync());
	}

	[Fact]
	public async Task RetryContinuationNonAdmission_RecordsOneTerminalFailure()
	{
		var fixture = await PriorityFixture.CreateAsync();
		await fixture.Scheduler.ResetDuplicateCheckForRequestAsync(fixture.Request);
		Assert.False(await fixture.ContinueAsync());
		fixture.Statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}
	[Fact]
	public async Task DataFlowFailure_RealPriorityScheduler_ReopensExactlyOneSuccessor()
	{
		const string owner = "retry-integration";
		using var scheduler = new PriorityQueueDistinctBfsScheduler(
			new PriorityHashSetDuplicateRemover(), new RequestHasher(new MurmurHashAlgorithmService()));
		await scheduler.InitializeAsync(owner);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object,
			Mock.Of<IStatisticsClient>(), Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(),
			new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { AllowDuplicatedCompletedRequests = true });
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)
			.SetValue(spider, new SpiderId(owner, owner));
		var request = new Request("https://example.test/retry-integration") { Owner = owner, Timeout = 15_000 };
		Assert.Equal(1, await scheduler.EnqueueAsync([request]));
		var claimed = Assert.Single(await scheduler.DequeueAsync());
		var response = new Response { StatusCode = HttpStatusCode.OK };
		var method = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic);

		await Assert.IsAssignableFrom<Task>(method.Invoke(spider, [claimed, response, Array.Empty<byte>()]));

		Assert.Equal(1, claimed.RequestedTimes);
		Assert.Single(await scheduler.DequeueAsync());
	}

	[Fact]
	public async Task DataFlowFailure_AdvancesRetryCountBeforeRequeue()
	{
		var scheduler = new Mock<IScheduler>();
		scheduler.Setup(value => value.FailAsync(It.IsAny<Request>())).Returns(Task.CompletedTask);
		scheduler.Setup(value => value.EnqueueAsync(It.IsAny<IEnumerable<Request>>())).ReturnsAsync(1);
		var scope = new Mock<IServiceScope>();
		scope.SetupGet(value => value.ServiceProvider).Returns(Mock.Of<IServiceProvider>());
		var scopeFactory = new Mock<IServiceScopeFactory>();
		scopeFactory.Setup(value => value.CreateScope()).Returns(scope.Object);
		var serviceProvider = new Mock<IServiceProvider>();
		serviceProvider.Setup(value => value.GetService(typeof(IServiceScopeFactory))).Returns(scopeFactory.Object);
		var queue = new Mock<IMessageQueue>();
		queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(serviceProvider.Object, scheduler.Object, queue.Object,
			Mock.Of<IStatisticsClient>(), Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(),
			new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services);
		var request = new Request("https://example.test/retry") { Hash = "stable", Timeout = 15_000 };
		var response = new Response { StatusCode = HttpStatusCode.OK };
		var method = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic);

		await Assert.IsAssignableFrom<Task>(method.Invoke(spider, [request, response, Array.Empty<byte>()]));

		Assert.Equal(1, request.RequestedTimes);
		scheduler.Verify(value => value.EnqueueAsync(It.Is<IEnumerable<Request>>(items => ReferenceEquals(items.Single(), request))), Times.Once);
	}

	[Fact]
	public async Task FinalDataFlowFailure_ClosesClaimedSchedulerVersionExactlyOnce()
	{
		var scheduler = new Mock<IScheduler>();
		scheduler.Setup(value => value.FailAsync(It.IsAny<Request>())).Returns(Task.CompletedTask);
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var scope = new Mock<IServiceScope>();
		scope.SetupGet(value => value.ServiceProvider).Returns(Mock.Of<IServiceProvider>());
		var scopeFactory = new Mock<IServiceScopeFactory>();
		scopeFactory.Setup(value => value.CreateScope()).Returns(scope.Object);
		var serviceProvider = new Mock<IServiceProvider>();
		serviceProvider.Setup(value => value.GetService(typeof(IServiceScopeFactory))).Returns(scopeFactory.Object);
		var queue = new Mock<IMessageQueue>(); queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(serviceProvider.Object, scheduler.Object, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { RetriedTimes = 0 });
		var request = new Request("https://example.test/final-dataflow") { Hash = "final-dataflow", Timeout = 15_000 };
		var response = new Response { StatusCode = HttpStatusCode.OK };
		var method = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic);

		await Assert.IsAssignableFrom<Task>(method.Invoke(spider, [request, response, Array.Empty<byte>()]));

		scheduler.Verify(value => value.FailAsync(request), Times.Once);
		statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}

	[Fact]
	public async Task FinalDataFlowFailure_ThrowingSchedulerClose_StillReportsTerminalOutcomeExactlyOnce()
	{
		var scheduler = new Mock<IScheduler>();
		scheduler.Setup(value => value.FailAsync(It.IsAny<Request>())).ThrowsAsync(new InvalidOperationException("fail transition failed"));
		var statistics = new Mock<IStatisticsClient>();
		statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
		var scope = new Mock<IServiceScope>();
		scope.SetupGet(value => value.ServiceProvider).Returns(Mock.Of<IServiceProvider>());
		var scopeFactory = new Mock<IServiceScopeFactory>();
		scopeFactory.Setup(value => value.CreateScope()).Returns(scope.Object);
		var serviceProvider = new Mock<IServiceProvider>();
		serviceProvider.Setup(value => value.GetService(typeof(IServiceScopeFactory))).Returns(scopeFactory.Object);
		var queue = new Mock<IMessageQueue>(); queue.SetupGet(value => value.IsDistributed).Returns(false);
		var services = new DependenceServices(serviceProvider.Object, scheduler.Object, queue.Object, statistics.Object,
			Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
		var spider = new ThrowingFlowSpider(services, new SpiderOptions { RetriedTimes = 0 });
		var request = new Request("https://example.test/final-dataflow-throw") { Hash = "final-dataflow-throw", Timeout = 15_000 };
		var response = new Response { StatusCode = HttpStatusCode.OK };
		var method = typeof(Spider).GetMethod("HandleResponseAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

		await Assert.IsAssignableFrom<Task>(method.Invoke(spider, [request, response, Array.Empty<byte>()]));

		scheduler.Verify(value => value.FailAsync(request), Times.Once);
		Assert.Equal(1, spider.FailureFeedbackCount);
		Assert.Equal(1, spider.RequestErrorCount);
		statistics.Verify(value => value.IncreaseFailureAsync(It.IsAny<string>()), Times.Once);
	}
    [Theory]
    [InlineData((int)ExtraHttpStatusCode.ConnectionError)]
    [InlineData((int)ExtraHttpStatusCode.Timeout)]
    public void TransportFailuresAreRetryable(int statusCode)
    {
        Assert.True(Spider.IsRetryableFailure((HttpStatusCode)statusCode));
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden)]
    [InlineData(HttpStatusCode.RequestTimeout)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    [InlineData(HttpStatusCode.InternalServerError)]
    [InlineData(HttpStatusCode.BadGateway)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    public void HttpFailuresAreNotRetryable(HttpStatusCode statusCode)
    {
        Assert.False(Spider.IsRetryableFailure(statusCode));
    }

    [Fact]
    public async Task RetryableStatus0_RequeuesAndDoesNotEmitTerminalError()
    {
        var actions = new ActionRecorder();

        var disposition = await ApplyAsync(
            (HttpStatusCode)ExtraHttpStatusCode.ConnectionError,
            requestedTimes: 0,
            retriedTimes: 1,
            actions);

        Assert.Equal(Spider.FailureDisposition.RetryWithTimeoutFeedback, disposition);
        Assert.Equal(["requeue", "timeout-feedback"], actions.Ledger);
        AssertCounts(actions, requeue: 1, timeoutFeedback: 1, terminalFailure: 0, terminalError: 0);
    }

    [Fact]
    public async Task Status0UntilExhausted_EmitsOneTerminalError()
    {
        var actions = new ActionRecorder();

        var firstDisposition = await ApplyAsync(
            (HttpStatusCode)ExtraHttpStatusCode.ConnectionError,
            requestedTimes: 0,
            retriedTimes: 1,
            actions);
        var secondDisposition = await ApplyAsync(
            (HttpStatusCode)ExtraHttpStatusCode.ConnectionError,
            requestedTimes: 1,
            retriedTimes: 1,
            actions);

        Assert.Equal(Spider.FailureDisposition.RetryWithTimeoutFeedback, firstDisposition);
        Assert.Equal(Spider.FailureDisposition.TerminalError, secondDisposition);
        Assert.Equal(
            ["requeue", "timeout-feedback", "record-terminal-failure", "terminal-error"],
            actions.Ledger);
        AssertCounts(actions, requeue: 1, timeoutFeedback: 1, terminalFailure: 1, terminalError: 1);
    }

    [Fact]
    public async Task RetryableStatus4_PreservesTimeoutFeedback()
    {
        var actions = new ActionRecorder();

        var disposition = await ApplyAsync(
            (HttpStatusCode)ExtraHttpStatusCode.Timeout,
            requestedTimes: 0,
            retriedTimes: 1,
            actions);

        Assert.Equal(Spider.FailureDisposition.RetryWithTimeoutFeedback, disposition);
        Assert.Equal(["requeue", "timeout-feedback"], actions.Ledger);
        AssertCounts(actions, requeue: 1, timeoutFeedback: 1, terminalFailure: 0, terminalError: 0);
    }

    [Fact]
    public async Task ExhaustedStatus4_UsesOneTerminalTimeoutPath()
    {
        var actions = new ActionRecorder();

        var disposition = await ApplyAsync(
            (HttpStatusCode)ExtraHttpStatusCode.Timeout,
            requestedTimes: 2,
            retriedTimes: 1,
            actions);

        Assert.Equal(Spider.FailureDisposition.TerminalTimeout, disposition);
        Assert.Equal(["record-terminal-failure", "timeout-feedback"], actions.Ledger);
        AssertCounts(actions, requeue: 0, timeoutFeedback: 1, terminalFailure: 1, terminalError: 0);
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden)]
    [InlineData(HttpStatusCode.RequestTimeout)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    [InlineData(HttpStatusCode.InternalServerError)]
    [InlineData(HttpStatusCode.BadGateway)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    public async Task NonRetryableHttpError_IsTerminalWithoutRetry(HttpStatusCode statusCode)
    {
        var actions = new ActionRecorder();

        var disposition = await ApplyAsync(statusCode, requestedTimes: 1, retriedTimes: 1, actions);

        Assert.Equal(Spider.FailureDisposition.TerminalError, disposition);
        Assert.Equal(["record-terminal-failure", "terminal-error"], actions.Ledger);
        AssertCounts(actions, requeue: 0, timeoutFeedback: 0, terminalFailure: 1, terminalError: 1);
    }

    private static Task<Spider.FailureDisposition> ApplyAsync(
        HttpStatusCode statusCode,
        int requestedTimes,
        int retriedTimes,
        ActionRecorder actions) =>
        Spider.ApplyFailureDispositionAsync(
            statusCode,
            requestedTimes,
            retriedTimes,
            actions.RequeueAsync,
            actions.RecordTerminalFailureAsync,
            actions.NotifyTimeout,
            actions.NotifyError);

    private static void AssertCounts(
        ActionRecorder actions,
        int requeue,
        int timeoutFeedback,
        int terminalFailure,
        int terminalError)
    {
        Assert.Equal(requeue, actions.RequeueCount);
        Assert.Equal(timeoutFeedback, actions.TimeoutFeedbackCount);
        Assert.Equal(terminalFailure, actions.TerminalFailureCount);
        Assert.Equal(terminalError, actions.TerminalErrorCount);
    }

	private sealed class ActionRecorder
    {
        public List<string> Ledger { get; } = [];

        public int RequeueCount { get; private set; }

        public int TimeoutFeedbackCount { get; private set; }

        public int TerminalFailureCount { get; private set; }

        public int TerminalErrorCount { get; private set; }

        public Task RequeueAsync()
        {
            RequeueCount++;
            Ledger.Add("requeue");
            return Task.CompletedTask;
        }

        public Task RecordTerminalFailureAsync()
        {
            TerminalFailureCount++;
            Ledger.Add("record-terminal-failure");
            return Task.CompletedTask;
        }

        public void NotifyTimeout()
        {
            TimeoutFeedbackCount++;
            Ledger.Add("timeout-feedback");
        }

        public void NotifyError()
        {
            TerminalErrorCount++;
            Ledger.Add("terminal-error");
		}
	}

	private sealed class ThrowingFlowSpider : Spider
	{
		public ThrowingFlowSpider(DependenceServices services, SpiderOptions options = null)
			: base(Microsoft.Extensions.Options.Options.Create(options ?? new SpiderOptions()), services, NullLogger<Spider>.Instance)
		{
			AddDataFlow(new ThrowingDataFlow());
			OnRequestError += (_, _) => RequestErrorCount++;
			OnRequestTimeout += _ => LegacyTimeoutObservationCount++;
		}

		public int RequestErrorCount { get; private set; }
		public int FailureFeedbackCount { get; private set; }
		public int LegacyTimeoutObservationCount { get; private set; }

		protected override FailureFeedbackDecision OnFailureObserved(RequestFailureContext context, Response response)
		{
			FailureFeedbackCount++;
			return FailureFeedbackDecision.ContinueRetry;
		}

		protected override Task InitializeAsync(System.Threading.CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class SuccessfulSpider : Spider
	{
		public SuccessfulSpider(DependenceServices services, SpiderOptions options)
			: base(Microsoft.Extensions.Options.Options.Create(options), services, NullLogger<Spider>.Instance) { }
		public Task<int> AddForTestAsync(Request request) => AddRequestsAsync(request);
		protected override Task InitializeAsync(System.Threading.CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class ThrowingDataFlow : IDataFlow
	{
		public Task InitializeAsync() => Task.CompletedTask;
		public void SetLogger(Microsoft.Extensions.Logging.ILogger logger) { }
		public Task HandleAsync(DataFlowContext context) => Task.FromException(new InvalidOperationException("data flow failure"));
		public void Dispose() { }
	}

	private sealed class TransportFixture : IDisposable
	{
		private const string Owner = "priority-transport";
		private readonly RequestedQueue _requestedQueue;
		private readonly AsyncMessageConsumer<byte[]> _consumer;

		private TransportFixture(RecordingPriorityScheduler scheduler, ObservingSpider spider, Request request,
			Mock<IStatisticsClient> statistics, RequestedQueue requestedQueue, AsyncMessageConsumer<byte[]> consumer)
		{
			Scheduler = scheduler;
			Spider = spider;
			Request = request;
			Statistics = statistics;
			_requestedQueue = requestedQueue;
			_consumer = consumer;
		}

		public RecordingPriorityScheduler Scheduler { get; }
		public ObservingSpider Spider { get; }
		public Request Request { get; }
		public Mock<IStatisticsClient> Statistics { get; }

		public static async Task<TransportFixture> CreateAsync(int retriedTimes, bool allowDuplicatedCompletedRequests = false, bool rejectContinuations = false)
		{
			var scheduler = new RecordingPriorityScheduler { RejectContinuations = rejectContinuations };
			await scheduler.InitializeAsync(Owner);
			var statistics = new Mock<IStatisticsClient>();
			statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
			var queue = new Mock<IMessageQueue>();
			queue.SetupGet(value => value.IsDistributed).Returns(false);
			AsyncMessageConsumer<byte[]> consumer = null;
			queue.Setup(value => value.ConsumeAsync(It.IsAny<AsyncMessageConsumer<byte[]>>(), It.IsAny<System.Threading.CancellationToken>()))
				.Callback<AsyncMessageConsumer<byte[]>, System.Threading.CancellationToken>((value, _) => consumer = value)
				.Returns(Task.CompletedTask);
			var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object,
				Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
			var spider = new ObservingSpider(services, new SpiderOptions { RetriedTimes = retriedTimes, AllowDuplicatedCompletedRequests = allowDuplicatedCompletedRequests });
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(spider, new SpiderId(Owner, Owner));
			var request = new Request("https://example.test/transport") { Owner = Owner, Timeout = 15_000 };
			Assert.Equal(1, await scheduler.EnqueueAsync([request]));
			request = Assert.Single(await scheduler.DequeueAsync());
			request.AttemptId = Guid.NewGuid();
			var requestedQueue = Assert.IsType<RequestedQueue>(typeof(Spider).GetField("_requestedQueue", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(spider));
			Assert.True(requestedQueue.Enqueue(request));
			var register = typeof(Spider).GetMethod("RegisterConsumerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
			await Assert.IsAssignableFrom<Task>(register.Invoke(spider, [System.Threading.CancellationToken.None]));
			return new TransportFixture(scheduler, spider, request, statistics, requestedQueue, Assert.IsType<AsyncMessageConsumer<byte[]>>(consumer));
		}

		public async Task DeliverTransportFailureAsync(HttpStatusCode statusCode = (HttpStatusCode)ExtraHttpStatusCode.ConnectionError, RequestFailureKind failureKind = RequestFailureKind.Connection)
		{
			var response = new Response
			{
				Version = new Version(1, 1),
				StatusCode = statusCode,
				FailureKind = failureKind,
				RequestHash = Request.Hash,
				AttemptId = Request.AttemptId
			};
			var bytes = response.Serialize();
			var deserialized = Assert.IsType<Response>(await bytes.DeserializeAsync());
			Assert.Equal(Request.Hash, deserialized.RequestHash);
			Assert.Equal(Request.AttemptId, deserialized.AttemptId);
			await _consumer.InvokeAsync(bytes);
		}

		public void TimeoutActiveRequest()
		{
			var entries = typeof(RequestedQueue).GetField("_dict", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_requestedQueue)!;
			var values = entries.GetType().GetProperty("Values")!.GetValue(entries)!;
			var enumerator = values.GetType().GetMethod("GetEnumerator")!.Invoke(values, null)!;
			Assert.True((bool)enumerator.GetType().GetMethod("MoveNext")!.Invoke(enumerator, null)!);
			var active = enumerator.GetType().GetProperty("Current")!.GetValue(enumerator)!;
			typeof(RequestedQueue).GetMethod("Timeout", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(_requestedQueue, [active]);
		}

		public async Task DeliverDeadlineAsync()
		{
			TimeoutActiveRequest();
			var handle = typeof(Spider).GetMethod("HandleTimeoutRequestAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
			await Assert.IsAssignableFrom<Task>(handle.Invoke(Spider, null));
		}

		public void Dispose() => Scheduler.Dispose();
	}

	private sealed class ObservingSpider : Spider
	{
		public ObservingSpider(DependenceServices services, SpiderOptions options)
			: base(Microsoft.Extensions.Options.Options.Create(options), services, NullLogger<Spider>.Instance)
		{
			OnRequestError += (_, _) => RequestErrorCount++;
			OnRequestTimeout += _ => LegacyTimeoutObservationCount++;
		}

		public int RequestErrorCount { get; private set; }
		public int FailureFeedbackCount { get; private set; }
		public int LegacyTimeoutObservationCount { get; private set; }

		protected override FailureFeedbackDecision OnFailureObserved(RequestFailureContext context, Response response)
		{
			FailureFeedbackCount++;
			return FailureFeedbackDecision.ContinueRetry;
		}

		protected override Task InitializeAsync(System.Threading.CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class RecordingPriorityScheduler : IScheduler, IEmptyScheduler, IContinuationScheduler
	{
		private readonly PriorityQueueDistinctBfsScheduler _inner = new(new PriorityHashSetDuplicateRemover(), new RequestHasher(new MurmurHashAlgorithmService()));
		public int FailCount { get; private set; }
		public bool RejectContinuations { get; set; }
		public bool ThrowOnFail { get; set; }
		public bool ThrowCancellationOnFail { get; set; }
		public bool ThrowOnContinuation { get; set; }
		public Task InitializeAsync(string spiderId) => _inner.InitializeAsync(spiderId);
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1) => _inner.DequeueAsync(count);
		public Task<int> EnqueueAsync(IEnumerable<Request> requests) => _inner.EnqueueAsync(requests);
		Task<int> IContinuationScheduler.EnqueueContinuationAsync(IEnumerable<Request> requests)
		{
			if (ThrowOnContinuation) throw new InvalidOperationException("continuation failed");
			return RejectContinuations ? Task.FromResult(0) : ((IContinuationScheduler)_inner).EnqueueContinuationAsync(requests);
		}
		public Task<long> GetTotalAsync() => _inner.GetTotalAsync();
		public Task ResetDuplicateCheckAsync() => _inner.ResetDuplicateCheckAsync();
		public Task ResetDuplicateCheckForRequestAsync(Request request) => _inner.ResetDuplicateCheckForRequestAsync(request);
		public Task SuccessAsync(Request request) => _inner.SuccessAsync(request);
		public async Task FailAsync(Request request)
		{
			FailCount++;
			if (ThrowCancellationOnFail) throw new OperationCanceledException();
			if (ThrowOnFail) throw new InvalidOperationException("fail transition failed");
			await _inner.FailAsync(request);
		}
		public bool IsEmpty() => _inner.IsEmpty();
		public void Dispose() => _inner.Dispose();
	}

	private sealed class PriorityFixture : IDisposable
	{
		private const string Owner = "priority-retry";
		private PriorityFixture(PriorityQueueDistinctBfsScheduler scheduler, ThrowingFlowSpider spider, Request request, Mock<IStatisticsClient> statistics)
		{ Scheduler = scheduler; Spider = spider; Request = request; Statistics = statistics; }
		public PriorityQueueDistinctBfsScheduler Scheduler { get; }
		public ThrowingFlowSpider Spider { get; }
		public Request Request { get; }
		public Mock<IStatisticsClient> Statistics { get; }
		public int RetriedTimes => 3;

		public static async Task<PriorityFixture> CreateAsync(bool allowDuplicatedCompletedRequests = false)
		{
			var scheduler = new PriorityQueueDistinctBfsScheduler(new PriorityHashSetDuplicateRemover(), new RequestHasher(new MurmurHashAlgorithmService()));
			await scheduler.InitializeAsync(Owner);
			var statistics = new Mock<IStatisticsClient>();
			statistics.Setup(value => value.IncreaseFailureAsync(It.IsAny<string>())).Returns(Task.CompletedTask);
			var queue = new Mock<IMessageQueue>(); queue.SetupGet(value => value.IsDistributed).Returns(false);
			var services = new DependenceServices(Mock.Of<IServiceProvider>(), scheduler, queue.Object, statistics.Object, Mock.Of<IHostApplicationLifetime>(), new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>()));
			var spider = new ThrowingFlowSpider(services, new SpiderOptions { RetriedTimes = 3, AllowDuplicatedCompletedRequests = allowDuplicatedCompletedRequests });
			typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic).SetValue(spider, new SpiderId(Owner, Owner));
			var request = new Request("https://example.test/priority-retry") { Owner = Owner, Timeout = 15000 };
			await scheduler.EnqueueAsync([request]);
			request = Assert.Single(await scheduler.DequeueAsync());
			return new PriorityFixture(scheduler, spider, request, statistics);
		}

		public async Task<bool> ContinueAsync() => await Assert.IsType<Task<bool>>(ContinueRetryMethod.Invoke(Spider, [Request]));
		public void Dispose() => Scheduler.Dispose();
	}
}
