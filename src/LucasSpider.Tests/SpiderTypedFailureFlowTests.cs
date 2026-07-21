using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using HWT;
using LucasSpider.Extensions;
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

public sealed class SpiderTypedFailureFlowTests
{
    private static readonly MethodInfo ApplyTypedFailureDispositionMethod = GetRequiredMethod("ApplyTypedFailureDispositionAsync");
    private static readonly MethodInfo NotifyFailureObservedMethod = GetRequiredMethod("NotifyFailureObserved");
    private static readonly MethodInfo PublishRequestMessagesMethod = GetRequiredMethod("PublishRequestMessagesAsync");
    private static readonly MethodInfo PublishOutcomeMethod = GetRequiredMethod("PublishRequestMessagesWithOutcomeAsync");
    private static readonly FieldInfo ActiveRegistrationField = typeof(Spider).GetField(
        "_registerActiveRequest",
        BindingFlags.Instance | BindingFlags.NonPublic) ?? throw new InvalidOperationException("Spider active-registration seam was not found.");
    private static readonly FieldInfo RequestedQueueField = typeof(Spider).GetField(
        "_requestedQueue",
        BindingFlags.Instance | BindingFlags.NonPublic) ?? throw new InvalidOperationException("Spider requested queue field was not found.");

    [Fact]
    public async Task RetryableFailure_ObservesFeedbackBeforeRequeue()
    {
        // Arrange
        TestSpider spider = CreateSpider(out _);
        List<string> ledger = [];
        RequestFailureContext context = CreateContext(retryEligible: true, RequestFailureKind.Timeout);

        // Act
        Spider.FailureDisposition disposition = await ApplyAsync(
            spider,
            context,
            () =>
            {
                ledger.Add("requeue");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("terminal");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("feedback");
                return FailureFeedbackDecision.ContinueRetry;
            });

        // Assert
        Assert.Equal(Spider.FailureDisposition.RetryWithTimeoutFeedback, disposition);
        Assert.Equal(["feedback", "requeue"], ledger);
    }

    [Theory]
    [InlineData(FailureFeedbackDecision.Parked)]
    [InlineData(FailureFeedbackDecision.Retired)]
    public async Task RetiredHost_SuppressesImmediateRetry(FailureFeedbackDecision decision)
    {
        // Arrange
        TestSpider spider = CreateSpider(out _);
        List<string> ledger = [];
        RequestFailureContext context = CreateContext(retryEligible: true, RequestFailureKind.QueueDeadline);

        // Act
        Spider.FailureDisposition disposition = await ApplyAsync(
            spider,
            context,
            () =>
            {
                ledger.Add("requeue");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("terminal");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("feedback");
                return decision;
            });

        // Assert
        Assert.Equal(Spider.FailureDisposition.RetrySuppressed, disposition);
        Assert.Equal(["feedback"], ledger);
    }

    [Fact]
    public async Task ExhaustedTimeout_RecordsTerminalResultBeforeBreakerFeedback()
    {
        // Arrange
        TestSpider spider = CreateSpider(out _);
        List<string> ledger = [];
        RequestFailureContext context = CreateContext(retryEligible: false, RequestFailureKind.Timeout);

        // Act
        Spider.FailureDisposition disposition = await ApplyAsync(
            spider,
            context,
            () =>
            {
                ledger.Add("requeue");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("terminal");
                return Task.CompletedTask;
            },
            () =>
            {
                ledger.Add("feedback");
                return FailureFeedbackDecision.Retired;
            });

        // Assert
        Assert.Equal(Spider.FailureDisposition.TerminalTimeout, disposition);
        Assert.Equal(["terminal", "feedback"], ledger);
    }

    [Fact]
    public void NonTimeoutFailure_DoesNotRaiseLegacyTimeoutFeedback()
    {
        // Arrange
        TestSpider spider = CreateSpider(out _);
        Request request = CreateRequest();
        Response dnsResponse = Response.CreateFailedResponse(
            ResponseReasonPhraseConstants.NoResponse,
            request,
            RequestFailureKind.Dns);
        Response timeoutResponse = Response.CreateFailedResponse(
            ResponseReasonPhraseConstants.ConnectionTimedOut,
            request,
            RequestFailureKind.Timeout);

        // Act
        Notify(spider, CreateContext(true, RequestFailureKind.Dns), request, dnsResponse);
        Notify(spider, CreateContext(true, RequestFailureKind.Timeout), request, timeoutResponse);

        // Assert
        Assert.Equal(2, spider.ObservedContexts.Count);
        Assert.Equal(1, spider.LegacyTimeoutObservationCount);
    }

    [Fact]
    public async Task RegistrationRejection_DoesNotReportPublishSuccess()
	{
		TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
		ActiveRegistrationField.SetValue(spider, new Func<Request, bool>(_ => false));

		object result = PublishRequestMessagesMethod.Invoke(spider, [new[] { CreateRequest() }]);

		Assert.False(await Assert.IsType<Task<bool>>(result));
		messageQueue.Verify(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()), Times.Never);
	}

	[Fact]
    public async Task Dispatch_PreservesCorrelationAndRotatesAttemptIdentity()
    {
        // Arrange
        TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
        List<byte[]> publishedPayloads = [];
        messageQueue
            .Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()))
            .Callback<string, byte[]>((_, payload) => publishedPayloads.Add(payload))
            .Returns(Task.CompletedTask);
        Request request = CreateRequest();

        // Act
        await PublishAsync(spider, request);
        Guid correlationId = request.CorrelationId;
        Guid firstAttemptId = request.AttemptId;
        Request firstPublished = await publishedPayloads[0].DeserializeAsync<Request>();

        RequestedQueue queue = Assert.IsType<RequestedQueue>(RequestedQueueField.GetValue(spider));
        Assert.Same(request, queue.Dequeue(firstAttemptId, request.Hash));
        request.RequestedTimes = 1;

        await PublishAsync(spider, request);
        Request secondPublished = await publishedPayloads[1].DeserializeAsync<Request>();

        // Assert
        Assert.NotEqual(Guid.Empty, correlationId);
        Assert.Equal(correlationId, request.CorrelationId);
        Assert.Equal(correlationId, firstPublished.CorrelationId);
        Assert.Equal(correlationId, secondPublished.CorrelationId);
        Assert.NotEqual(firstAttemptId, request.AttemptId);
        Assert.Equal(firstAttemptId, firstPublished.AttemptId);
        Assert.Equal(request.AttemptId, secondPublished.AttemptId);
        Assert.Equal(1, firstPublished.AttemptNumber);
        Assert.Equal(2, secondPublished.AttemptNumber);
    }

    [Fact]
    public async Task BrokerThrow_RollsBackTheExactActiveAttempt()
    {
        TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
        messageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>()))
            .ThrowsAsync(new InvalidOperationException("broker unavailable"));
        Request request = CreateRequest();

        Assert.False(await PublishAsync(spider, request));

        RequestedQueue queue = Assert.IsType<RequestedQueue>(RequestedQueueField.GetValue(spider));
        Assert.Equal(0, queue.Count);
        Assert.Null(queue.Dequeue(request.AttemptId, request.Hash));
    }

    [Fact]
    public async Task ResponseBeforeBrokerFault_LeavesCompletionAsTheOnlyOwner()
    {
        TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
        var publishEntered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var failPublish = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        messageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>())).Returns(async () =>
        {
            publishEntered.TrySetResult(null);
            await failPublish.Task;
            throw new InvalidOperationException("broker unavailable");
        });
        Request request = CreateRequest();
        Task<string> publish = PublishOutcomeAsync(spider, request);
        await publishEntered.Task;

        RequestedQueue queue = Assert.IsType<RequestedQueue>(RequestedQueueField.GetValue(spider));
        Assert.Same(request, queue.Dequeue(request.AttemptId, request.Hash));
        failPublish.TrySetResult(null);

        Assert.Equal("CompletionOwnsSlot", await publish);
        Assert.Equal(0, queue.Count);
        Assert.Null(queue.Dequeue(request.AttemptId, request.Hash));
    }

    [Fact]
    public async Task DeadlineBeforeBrokerFault_LeavesCompletionAsTheOnlyOwner()
    {
        TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
        var publishEntered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var failPublish = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        messageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>())).Returns(async () =>
        {
            publishEntered.TrySetResult(null);
            await failPublish.Task;
            throw new InvalidOperationException("broker unavailable");
        });
        Request request = CreateRequest();
        Task<string> publish = PublishOutcomeAsync(spider, request);
        await publishEntered.Task;

        RequestedQueue queue = Assert.IsType<RequestedQueue>(RequestedQueueField.GetValue(spider));
        // This exact dequeue models the deadline drain: it owns the same active attempt before broker rollback.
        Assert.Same(request, queue.Dequeue(request.AttemptId, request.Hash));
        failPublish.TrySetResult(null);

        Assert.Equal("CompletionOwnsSlot", await publish);
        Assert.Equal(0, queue.Count);
        Assert.Null(queue.Dequeue(request.AttemptId, request.Hash));
    }

    [Fact]
    public async Task InFlightRelease_DoesNotEraseConcurrentAcquire()
    {
        TestSpider spider = CreateSpider(out _);
        FieldInfo count = typeof(Spider).GetField("_inFlightCount", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("Spider in-flight field was not found.");
        MethodInfo release = typeof(Spider).GetMethod("ReleaseInFlight", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("Spider release method was not found.");
        count.SetValue(spider, 1L);
        var entered = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        spider.BeforeInFlightReleaseCompare = () => { entered.TrySetResult(null); proceed.Task.GetAwaiter().GetResult(); };
        Task releasing = Task.Run(() => release.Invoke(spider, null));
        await entered.Task;
		count.SetValue(spider, 2L);
        proceed.TrySetResult(null);
        await releasing;
        Assert.Equal(1L, count.GetValue(spider));
    }

    [Fact]
    public async Task LateResponseForPriorAttempt_CannotRemoveActiveRetryAttempt()
    {
        TestSpider spider = CreateSpider(out Mock<IMessageQueue> messageQueue);
        messageQueue.Setup(queue => queue.PublishAsync(It.IsAny<string>(), It.IsAny<byte[]>())).Returns(Task.CompletedTask);
        Request request = CreateRequest();

        await PublishAsync(spider, request);
        Guid firstAttemptId = request.AttemptId;
        RequestedQueue queue = Assert.IsType<RequestedQueue>(RequestedQueueField.GetValue(spider));
        Assert.Same(request, queue.Dequeue(firstAttemptId, request.Hash));

        request.RequestedTimes = 1;
        await PublishAsync(spider, request);
        Guid retryAttemptId = request.AttemptId;

        Assert.NotEqual(firstAttemptId, retryAttemptId);
        Assert.Null(queue.Dequeue(firstAttemptId, request.Hash));
        Assert.Equal(1, queue.Count);
        Assert.Same(request, queue.Dequeue(retryAttemptId, request.Hash));
    }

    private static TestSpider CreateSpider(out Mock<IMessageQueue> messageQueue)
    {
        messageQueue = new Mock<IMessageQueue>(MockBehavior.Strict);
        messageQueue.SetupGet(queue => queue.IsDistributed).Returns(false);
        messageQueue.Setup(queue => queue.Dispose());

        Mock<IScheduler> scheduler = new(MockBehavior.Strict);
        scheduler.Setup(queue => queue.Dispose());

        DependenceServices services = new(
            Mock.Of<IServiceProvider>(),
            scheduler.Object,
            messageQueue.Object,
            Mock.Of<IStatisticsClient>(),
            Mock.Of<IHostApplicationLifetime>(),
            new ConfigurationBuilder().Build(),
            new HostBuilderContext(new Dictionary<object, object>()));

        return new TestSpider(services);
    }

    private static Request CreateRequest() => new("https://example.test/resource")
    {
        Hash = "request-hash",
        Timeout = 15_000
    };

    private static RequestFailureContext CreateContext(bool retryEligible, RequestFailureKind failureKind) => new()
    {
        RequestUri = new Uri("https://example.test/resource"),
        NormalizedHost = "example.test",
        StatusCode = failureKind is RequestFailureKind.Timeout or RequestFailureKind.QueueDeadline
            ? (System.Net.HttpStatusCode)ExtraHttpStatusCode.Timeout
            : (System.Net.HttpStatusCode)ExtraHttpStatusCode.ConnectionError,
        FailureKind = failureKind,
        AttemptNumber = retryEligible ? 1 : 2,
        RetryEligible = retryEligible,
        Elapsed = TimeSpan.FromMilliseconds(50),
        CorrelationId = Guid.NewGuid(),
        AttemptId = Guid.NewGuid(),
        RequestHash = "request-hash",
        Source = "test",
        ConfiguredTimeoutMs = 15_000
    };

    private static async Task<Spider.FailureDisposition> ApplyAsync(
        Spider spider,
        RequestFailureContext context,
        Func<Task> requeueAsync,
        Func<Task> terminalAsync,
        Func<FailureFeedbackDecision> observe)
    {
        object result = ApplyTypedFailureDispositionMethod.Invoke(
            spider,
            [context, requeueAsync, terminalAsync, observe]);

        return await Assert.IsType<Task<Spider.FailureDisposition>>(result);
    }

    private static FailureFeedbackDecision Notify(
        Spider spider,
        RequestFailureContext context,
        Request request,
        Response response)
    {
        object result = NotifyFailureObservedMethod.Invoke(spider, [context, request, response]);
        return Assert.IsType<FailureFeedbackDecision>(result);
    }

    private static async Task<bool> PublishAsync(Spider spider, Request request)
    {
        object result = PublishRequestMessagesMethod.Invoke(spider, [new[] { request }]);
        return await Assert.IsType<Task<bool>>(result);
    }

    private static async Task<string> PublishOutcomeAsync(Spider spider, Request request)
    {
        var task = Assert.IsAssignableFrom<Task>(PublishOutcomeMethod.Invoke(spider, [new[] { request }]));
        await task;
        return task.GetType().GetProperty("Result")!.GetValue(task)!.ToString()!;
    }

    private static MethodInfo GetRequiredMethod(string name) => typeof(Spider).GetMethod(
        name,
        BindingFlags.Instance | BindingFlags.NonPublic) ?? throw new InvalidOperationException($"Spider.{name} was not found.");

    private sealed class TestSpider : Spider
    {
        public TestSpider(DependenceServices services)
            : base(
                Microsoft.Extensions.Options.Options.Create(new SpiderOptions()),
                services,
                NullLogger<Spider>.Instance,
                NullLogger<HashedWheelTimer>.Instance)
        {
            OnRequestTimeout += _ => LegacyTimeoutObservationCount++;
        }

        public List<RequestFailureContext> ObservedContexts { get; } = [];

        public int LegacyTimeoutObservationCount { get; private set; }

        protected override FailureFeedbackDecision OnFailureObserved(RequestFailureContext context, Response response)
        {
            ObservedContexts.Add(context);
            return FailureFeedbackDecision.ContinueRetry;
        }

        protected override Task InitializeAsync(CancellationToken stoppingToken = default) => Task.CompletedTask;
    }
}
