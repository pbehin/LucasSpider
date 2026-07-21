using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using LucasSpider.Infrastructure;
using LucasSpider.MessageQueue;
using LucasSpider.Http;
using LucasSpider.Scheduler;
using LucasSpider.Statistics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace LucasSpider.Tests;

public sealed class SchedulerCompatibilityTests
{
	[Fact]
	public async Task LegacyScheduler_ImplementsOriginalEnqueueContract()
	{
		IScheduler scheduler = new LegacyScheduler();
		Assert.Equal(1, await scheduler.EnqueueAsync([new Request("https://example.test/legacy")]));
	}

	[Fact]
	public void LegacyFailedResponseHashOverloadsRemainSourceCompatible()
	{
		var response = Response.CreateFailedResponse("legacy failure", "stable-request-hash");
		var typed = Response.CreateFailedResponse("legacy timeout", "stable-request-hash", RequestFailureKind.Timeout);
		var exception = Response.CreateFailedResponse(new InvalidOperationException("legacy exception"), "stable-request-hash");

		Assert.Equal("stable-request-hash", response.RequestHash);
		Assert.Equal(RequestFailureKind.Timeout, typed.FailureKind);
		Assert.Equal("stable-request-hash", exception.RequestHash);
		Assert.Null(response.OriginalRequestUri);
		Assert.Null(response.TargetUrl);
		Assert.Null(exception.OriginalRequestUri);
		Assert.Null(exception.TargetUrl);
	}

	[Fact]
	public async Task LegacySchedulerAdapter_AdmitsSingletonPrefixAndAppliesNormalPreprocessing()
	{
		var scheduler = new PartiallyAcceptingLegacyScheduler();
		var context = new HostBuilderContext(new Dictionary<object, object>());
		context.Properties[Const.DefaultDownloader] = "test-downloader";
		var spider = new AdmissionTestSpider(new DependenceServices(
			new EmptyProvider(), scheduler, new EmptyQueue(), new EmptyStatistics(), null!,
			new ConfigurationBuilder().Build(), context));
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!
			.SetValue(spider, new SpiderId("legacy-adapter", "legacy-adapter"));
		var first = new Request("https://example.test/legacy/first");
		var rejected = new Request("https://example.test/legacy/rejected");
		var third = new Request("https://example.test/legacy/third");

		IReadOnlyList<Request> accepted = await spider.AddExactForTestAsync([first, rejected, third]);

		Assert.Collection(accepted, request => Assert.Same(first, request), request => Assert.Same(third, request));
		Assert.Equal([first, rejected, third], scheduler.SingletonCalls);
		Assert.All(scheduler.SingletonCalls, request =>
		{
			Assert.Equal("legacy-adapter", request.Owner);
			Assert.Equal("test-downloader", request.Downloader);
		});
	}

	[Fact]
	public async Task LegacySchedulerAdapter_CancellationAfterFirstAccepted_ReturnsOwnedPrefix()
	{
		using var cancellation = new System.Threading.CancellationTokenSource();
		var scheduler = new CancellingLegacyScheduler(cancellation);
		var spider = new AdmissionTestSpider(new DependenceServices(new EmptyProvider(), scheduler, new EmptyQueue(), new EmptyStatistics(), null!,
			new ConfigurationBuilder().Build(), new HostBuilderContext(new Dictionary<object, object>())));
		typeof(Spider).GetProperty("SpiderId", BindingFlags.Instance | BindingFlags.NonPublic)!
			.SetValue(spider, new SpiderId("legacy-cancellation", "legacy-cancellation"));
		var first = new Request("https://example.test/legacy-cancel/first");
		var second = new Request("https://example.test/legacy-cancel/second");

		IReadOnlyList<Request> accepted = await spider.AddExactForTestAsync([first, second], cancellation.Token);

		Assert.Collection(accepted, request => Assert.Same(first, request));
		Assert.Single(scheduler.SingletonCalls);
	}

	private sealed class LegacyScheduler : IScheduler
	{
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1) => Task.FromResult<IEnumerable<Request>>([]);
		public Task<int> EnqueueAsync(IEnumerable<Request> requests) => Task.FromResult(1);
		public Task<long> GetTotalAsync() => Task.FromResult(0L);
		public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
		public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public Task FailAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}

	private class PartiallyAcceptingLegacyScheduler : IScheduler
	{
		public List<Request> SingletonCalls { get; } = [];
		public Task InitializeAsync(string spiderId) => Task.CompletedTask;
		public Task<IEnumerable<Request>> DequeueAsync(int count = 1) => Task.FromResult<IEnumerable<Request>>([]);
		public virtual Task<int> EnqueueAsync(IEnumerable<Request> requests)
		{
			Request request = Assert.Single(requests);
			SingletonCalls.Add(request);
			return Task.FromResult(SingletonCalls.Count == 2 ? 0 : 1);
		}
		public Task<long> GetTotalAsync() => Task.FromResult(0L);
		public Task ResetDuplicateCheckAsync() => Task.CompletedTask;
		public Task ResetDuplicateCheckForRequestAsync(Request request) => Task.CompletedTask;
		public Task SuccessAsync(Request request) => Task.CompletedTask;
		public Task FailAsync(Request request) => Task.CompletedTask;
		public void Dispose() { }
	}

	private sealed class CancellingLegacyScheduler(System.Threading.CancellationTokenSource cancellation) : PartiallyAcceptingLegacyScheduler
	{
		public override Task<int> EnqueueAsync(IEnumerable<Request> requests)
		{
			Task<int> result = base.EnqueueAsync(requests);
			cancellation.Cancel();
			return result;
		}
	}

	private sealed class AdmissionTestSpider : Spider
	{
		public AdmissionTestSpider(DependenceServices services) : base(Microsoft.Extensions.Options.Options.Create(new SpiderOptions { Speed = 1, DefaultTimeout = 30_000 }), services, NullLogger<Spider>.Instance) { }
		public Task<IReadOnlyList<Request>> AddExactForTestAsync(IEnumerable<Request> requests, System.Threading.CancellationToken cancellationToken = default) => AddRequestsWithResultAsync(requests, cancellationToken);
		protected override Task InitializeAsync(System.Threading.CancellationToken stoppingToken = default) => Task.CompletedTask;
	}

	private sealed class EmptyProvider : IServiceProvider { public object GetService(System.Type serviceType) => null; }
	private sealed class EmptyQueue : IMessageQueue
	{
		public bool IsDistributed => false;
		public Task PublishAsync(string queue, byte[] message) => Task.CompletedTask;
		public Task ConsumeAsync(AsyncMessageConsumer<byte[]> consumer, System.Threading.CancellationToken cancellationToken) => Task.CompletedTask;
		public void CloseQueue(string queue) { }
		public void Dispose() { }
	}
	private sealed class EmptyStatistics : IStatisticsClient
	{
		public Task IncreaseTotalAsync(string id, long count) => Task.CompletedTask;
		public Task IncreaseSuccessAsync(string id) => Task.CompletedTask;
		public Task IncreaseFailureAsync(string id) => Task.CompletedTask;
		public Task StartAsync(string id, string name) => Task.CompletedTask;
		public Task ExitAsync(string id) => Task.CompletedTask;
		public Task RegisterAgentAsync(string agentId, string agentName) => Task.CompletedTask;
		public Task IncreaseAgentSuccessAsync(string agentId, int elapsedMilliseconds) => Task.CompletedTask;
		public Task IncreaseAgentFailureAsync(string agentId, int elapsedMilliseconds) => Task.CompletedTask;
		public Task PrintAsync(string id) => Task.CompletedTask;
	}
}
