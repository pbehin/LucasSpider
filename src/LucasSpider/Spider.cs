using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Bert.RateLimiters;
using HWT;
using LucasSpider.Extensions;
using LucasSpider.DataFlow;
using LucasSpider.DataFlow.Parser;
using LucasSpider.DataFlow.Storage;
using LucasSpider.Downloader;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.MessageQueue;
using LucasSpider.RequestSupplier;
using LucasSpider.Scheduler;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

[assembly: InternalsVisibleTo("LucasSpider.Tests")]

namespace LucasSpider
{
	public abstract class Spider : BackgroundService
	{
		private readonly IList<IDataFlow> _dataFlows;
		private readonly IList<IRequestSupplier> _requestSuppliers;
		private readonly RequestedQueue _requestedQueue;
		private Func<Request, bool> _registerActiveRequest;
		private AsyncMessageConsumer<byte[]> _consumer;
		private readonly DependenceServices _services;
		private readonly string _defaultDownloader;
		private readonly IList<DataParser> _dataParsers;
		private readonly HashSet<string> _hosts;

		/// <summary>
		/// Signalled whenever a speed change message arrives so a throttled wait can wake early.
		/// </summary>
		private readonly SemaphoreSlim _speedChangeSignal = new(0);

		/// <summary>
		/// Number of requests currently dispatched and awaiting a response or timeout. Dispatch is capped at
		/// the live <see cref="SpiderOptions.Batch"/> value (re-read on every acquire) and the crawl is
		/// considered complete only when this returns to zero. Tracking in-flight directly - rather than via a
		/// fixed-size <see cref="SemaphoreSlim"/> whose maximum is frozen at construction - lets the cap change
		/// at runtime without the completion check desynchronising from a mutated Batch.
		/// </summary>
		private long _inFlightCount;
		// Internal deterministic ownership-race seam; application code never assigns it.
		internal Action BeforeInFlightReleaseCompare { get; set; }
		// Internal deterministic run-loop seam; production uses the bounded default delay.
		internal Func<CancellationToken, Task> WaitForInFlightOverride { get; set; }

		/// <summary>
		/// Raised only for genuine timeout and queue-deadline observations.
		/// </summary>
		protected event Action<Request[]> OnRequestTimeout;

		/// <summary>
		/// Raised only after a failed request has exhausted retries and become terminal.
		/// </summary>
		protected event Action<Request, Response> OnRequestError;

		/// <summary>
		/// Evaluates typed failure feedback before retry requeue, or after a terminal failure is recorded.
		/// </summary>
		/// <param name="context">Classified attempt failure.</param>
		/// <param name="response">Failure response, when the attempt reached a downloader.</param>
		/// <returns>Decision controlling immediate retry.</returns>
		protected virtual FailureFeedbackDecision OnFailureObserved(RequestFailureContext context, Response response) =>
			FailureFeedbackDecision.ContinueRetry;

		/// <summary>
		/// No new request events in scheduler
		/// </summary>
		protected event Action OnSchedulerEmpty;

		protected SpiderOptions Options { get; }

		/// <summary>
		/// Spider ID
		/// </summary>
		protected SpiderId SpiderId { get; private set; }

		/// <summary>
		/// Log interface
		/// </summary>
		protected ILogger Logger { get; }

		/// <summary>
		/// Is it a distributed crawler?
		/// </summary>
		protected bool IsDistributed => _services.MessageQueue.IsDistributed;

		protected Spider(IOptions<SpiderOptions> options,
			DependenceServices services,
			ILogger<Spider> logger,
			ILogger<HashedWheelTimer> hashedWheelTimerLogger = null
		)
		{
			Logger = logger;
			Options = options.Value;

			if (Options.Speed > 500)
			{
				throw new SpiderException("Speed should not be larger than 500");
			}

			if (Options.Speed < 0.01)
			{
				throw new SpiderException("Speed should not be smaller than 0.01");
			}

			if (Options.DefaultTimeout < 2000)
			{
				throw new SpiderException("The DefaultTimeout cannot be shorter than 2000 milliseconds");
			}

			_services = services;
			_requestedQueue = new RequestedQueue(logger, TimeSpan.FromMilliseconds(Options.QueueHandoffGraceMilliseconds));
			_registerActiveRequest = _requestedQueue.Enqueue;
			_requestSuppliers = new List<IRequestSupplier>();
			_dataFlows = new List<IDataFlow>();
			_dataParsers = new List<DataParser>();
			_hosts = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

			_defaultDownloader = _services.HostBuilderContext.Properties.ContainsKey(Const.DefaultDownloader)
				? _services.HostBuilderContext.Properties[Const.DefaultDownloader]?.ToString()
				: Downloaders.HttpClient;
		}

		/// <summary>
		/// Initialize Spider data
		/// </summary>
		/// <param name="stoppingToken"></param>
		/// <returns></returns>
		protected abstract Task InitializeAsync(CancellationToken stoppingToken = default);

		/// <summary>
		/// Get the Spider ID and name
		/// </summary>
		/// <returns></returns>
		protected virtual SpiderId GenerateSpiderId()
		{
			var id = Environment.GetEnvironmentVariable("DOTNET_SPIDER_ID");
			id = string.IsNullOrWhiteSpace(id) ? ObjectId.CreateId().ToString() : id;
			var name = Environment.GetEnvironmentVariable("DOTNET_SPIDER_NAME");
			return new SpiderId(id, name);
		}

		protected IDataFlow GetDefaultStorage()
		{
			return StorageUtilities.CreateStorage(Options.StorageType, _services.Configuration);
		}

		public override async Task StopAsync(CancellationToken cancellationToken)
		{
			_consumer?.Close();
			_services.MessageQueue.CloseQueue(SpiderId.Id);

			await base.StopAsync(cancellationToken);

			Dispose();

			Logger.LogInformation("Spider {SpiderId} stopped", SpiderId);
		}

		/// <summary>
		/// Configure a request (dequeued from Scheduler)
		/// </summary>
		/// <param name="request"></param>
		protected virtual void ConfigureRequest(Request request)
		{
		}

		/// <summary>Called after a request is successfully enqueued for download.</summary>
		protected virtual void OnRequestPublished(Request request)
		{
		}

		/// <summary>
		/// Acquires ownership of the final publish transition. Implementations may keep an application lock
		/// until <see cref="CompleteRequestPublish"/> so exclusion and dispatch have one atomic owner.
		/// </summary>
		protected virtual bool TryBeginRequestPublish(Request request) => true;

		/// <summary>Completes a publish transition started by <see cref="TryBeginRequestPublish"/>.</summary>
		protected virtual void CompleteRequestPublish(Request request, bool published)
		{
		}

		/// <summary>Returns whether the given URI currently has a published attempt awaiting completion.</summary>
		protected bool IsRequestInFlight(Uri requestUri) => requestUri != null &&
			_requestedQueue.Uris.Any(uri => uri != null &&
				string.Equals(uri.AbsoluteUri, requestUri.AbsoluteUri, StringComparison.Ordinal));

		protected virtual Spider AddRequestSupplier(IRequestSupplier requestSupplier)
		{
			requestSupplier.NotNull(nameof(requestSupplier));
			_requestSuppliers.Add(requestSupplier);
			return this;
		}

		protected virtual Spider AddDataFlow(IDataFlow dataFlow)
		{
			dataFlow.NotNull(nameof(dataFlow));
			_dataFlows.Add(dataFlow);
			return this;
		}

		protected async Task<int> AddRequestsAsync(int priority, params string[] requests)
		{
			if (requests == null || requests.Length == 0)
			{
				return 0;
			}

			return await AddRequestsAsync(requests.Select(uri => new Request(uri) { Priority = priority, Timeout = Options.DefaultTimeout, Headers = { UserAgent = Options.UserAgent } }));
		}

		protected Task<int> AddRequestsAsync(params string[] requests)
		{
			return AddRequestsAsync(0, requests);
		}

		protected async Task<int> AddRequestsAsync(params Request[] requests)
		{
			if (requests == null || requests.Length == 0)
			{
				return 0;
			}

			return await AddRequestsAsync(requests.AsEnumerable());
		}

		protected async Task<int> AddRequestsAsync(IEnumerable<Request> requests)
		{
			var requestedItems = requests?.ToList() ?? new List<Request>();
			var list = await PrepareRequestsForAdmissionAsync(requestedItems, CancellationToken.None).ConfigureAwait(false);

			var count = await _services.Scheduler.EnqueueAsync(list);
			if (count != requestedItems.Count || count != list.Count)
			{

			}
			Logger.LogInformation("{SpiderId} enqueued {Count} requests (from {ListCount}) into scheduler. number of requests {RequestCount}", SpiderId, count, list.Count, requestedItems.Count);
			return count;
		}

		/// <summary>Queues requests and returns only the original request objects accepted by the scheduler.</summary>
		protected async Task<IReadOnlyList<Request>> AddRequestsWithResultAsync(IEnumerable<Request> requests, CancellationToken cancellationToken = default)
		{
			var items = await PrepareRequestsForAdmissionAsync(requests?.ToList() ?? new List<Request>(), cancellationToken).ConfigureAwait(false);
			if (items.Count == 0) return items;
			if (_services.Scheduler is IAdmissionScheduler admissionScheduler)
			{
				return await admissionScheduler.EnqueueWithResultAsync(items, cancellationToken).ConfigureAwait(false);
			}
			var accepted = new List<Request>();
			foreach (Request item in items)
			{
				if (cancellationToken.IsCancellationRequested)
				{
					if (accepted.Count > 0) break;
					cancellationToken.ThrowIfCancellationRequested();
				}
				int count = await _services.Scheduler.EnqueueAsync([item]).ConfigureAwait(false);
				if (count == 0) continue;
				if (count != 1) throw new InvalidOperationException("Legacy scheduler returned an invalid singleton admission count.");
				accepted.Add(item);
			}
			return accepted;
		}

		private async Task<List<Request>> PrepareRequestsForAdmissionAsync(List<Request> requestedItems, CancellationToken cancellationToken)
		{
			var list = new List<Request>();
			foreach (Request request in requestedItems)
			{
				cancellationToken.ThrowIfCancellationRequested();
				if (string.IsNullOrWhiteSpace(request.Downloader) && !string.IsNullOrWhiteSpace(_defaultDownloader)) request.Downloader = _defaultDownloader;
				if (request.Downloader.Contains("PPPoE") && string.IsNullOrWhiteSpace(request.PPPoERegex)) throw new ArgumentException($"Request {request.RequestUri}, {request.Hash} set to use PPPoE but PPPoERegex is empty");
				if (request.RequestedTimes > Options.RetriedTimes) { await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id); continue; }
				if (Options.Depth > 0 && request.Depth > Options.Depth) continue;
				request.Owner = SpiderId.Id;
				list.Add(request);
			}
			return list;
		}

		protected override async Task ExecuteAsync(CancellationToken stoppingToken)
		{
			SpiderId = GenerateSpiderId();
			if (SpiderId.Id != SpiderId.Name)
			{
				Logger.LogInformation("Initializing spider {SpiderId}, {Name}", SpiderId, SpiderId.Name);
			}
			else
			{
				Logger.LogInformation("Initializing spider {SpiderId}", SpiderId);
			}
			await _services.StatisticsClient.StartAsync(SpiderId.Id, SpiderId.Name);
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await _services.Scheduler.InitializeAsync(SpiderId.Id);
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await InitializeAsync(stoppingToken);
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await InitializeDataFlowsAsync();
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await LoadRequestFromSuppliers(stoppingToken);
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await _services.StatisticsClient.IncreaseTotalAsync(SpiderId.Id, await _services.Scheduler.GetTotalAsync());
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await RegisterConsumerAsync(stoppingToken);
			if (stoppingToken.IsCancellationRequested)
			{
				return;
			}
			await RunAsync(stoppingToken);

			_consumer?.Close();
			_services.MessageQueue.CloseQueue(SpiderId.Id);
		}

		private async Task RegisterConsumerAsync(CancellationToken stoppingToken)
		{
			var topic = string.Format(Topics.Spider, SpiderId.Id);

			Logger.LogInformation("{SpiderId} register topic {topic}", SpiderId, topic);
			_consumer = new AsyncMessageConsumer<byte[]>(topic);
			_consumer.Received += async bytes =>
			{
				object message;
				try
				{
					message = await bytes.DeserializeAsync(stoppingToken);
					if (message == null)
					{
						return;
					}
				}
							catch (OperationCanceledException)
							{
								throw;
							}
							catch (Exception e)
				{
					Logger.LogError("Deserializing message failed: {e}", e);
					return;
				}

				switch (message)
				{
					case Messages.Spider.Exit exit:
						{
							var exitJson = System.Text.Json.JsonSerializer.Serialize(exit);
							Logger.LogInformation(
								"{SpiderId} received exit message {exitJson}", SpiderId, exitJson);
							if (exit.SpiderId == SpiderId.Id)
							{
								await ExitAsync();
							}

							break;
						}
					case Response response:
						{
							Logger.LogInformation(
								"{SpiderId} received response for request {RequestUri}, {Hash} from agent {Agent}, status code: {StatusCode}, elapsed: {Elapsed}ms",
								SpiderId, response.TargetUrl, response.RequestHash, response.Agent, response.StatusCode, response.Elapsed.TotalMilliseconds);
							var duplicatedUrls = _requestedQueue.Uris.Select(uri => uri.AbsoluteUri)
								.GroupBy(url => url).Where(grouping => grouping.Count() > 1)
								.Select(grouping => new { Url = grouping.Key, Count = grouping.Count() }).ToList();
							if (duplicatedUrls.Any())
							{
								Logger.LogWithProperties(logger => logger.LogWarning("{SpiderId} has duplicated URLs", SpiderId),
									("ServiceEventName", "Spider"),
									("ServiceEventType", "DuplicatedUrl"),
									("Urls", duplicatedUrls.Select(arg => arg.Url)),
									("UrlCounts", string.Join(", ", duplicatedUrls.Select(arg => $"{arg.Url} ({arg.Count})"))));
							}

							// 1. Remove the request from the request queue
							// 2. If it is a timeout request, it cannot be obtained through Dequeue, but will be obtained through _requestedQueue.GetAllTimeoutList()
							var request = _requestedQueue.Dequeue(response.AttemptId, response.RequestHash);

							if (request != null)
							{
								response.AttachRequestContext(request);
								try
								{
									if (response.StatusCode.IsSuccessStatusCode())
									{
										request.Agent = response.Agent;

										if (IsDistributed)
										{
											Logger.LogInformation(
												"{SpiderId} download {RequestUri}, {Hash} via {Agent} success",
												SpiderId, request.RequestUri, request.Hash, request.Agent);
										}

										// Whether the download is successful or not is determined by the crawler, not the Agent itself.
										await _services.StatisticsClient.IncreaseAgentSuccessAsync(response.Agent,
											response.Elapsed.Milliseconds);
										await HandleResponseAsync(request, response, bytes);
									}
									else
									{
										Logger.LogWarning(
											"{SpiderId} download {RequestUri}, {Hash} via {Agent} failed with status code: {StatusCode}, reason phrase: {ReasonPhrase}, speed {Speed}",
											SpiderId, request.RequestUri, request.Hash, response.Agent, response.StatusCode, response.ReasonPhrase, request.Speed);
										await _services.StatisticsClient.IncreaseAgentFailureAsync(response.Agent,
											response.Elapsed.Milliseconds);
										Logger.LogWarning(
											"{SpiderId} download {RequestUri}, {Hash} status code: {StatusCode} failed: {ReasonPhrase}",
											SpiderId, request.RequestUri, request.Hash, response.StatusCode, response.ReasonPhrase);

									var failureContext = CreateFailureContext(
										request,
										response,
										Options.RetriedTimes,
										response.FailureKind,
										response.Agent ?? request.Downloader);

									var schedulerClosureAttemptedByContinuation = false;
									var disposition = await ApplyTypedFailureDispositionWithContinuationAsync(
										failureContext,
										async () =>
										{
											var continuation = await ContinueRetryWithOutcomeAsync(request);
											schedulerClosureAttemptedByContinuation = true;
											if (continuation == RetryContinuationOutcome.Admitted)
											{
												Logger.LogInformation(
													"{SpiderId} download {RequestUri}, {Hash} via {Agent} failed with status code: {StatusCode}, reason phrase: {ReasonPhrase}, speed {Speed}. Retrying ({RequestedTimes}/{RetriedTimes})",
													SpiderId, request.RequestUri, request.Hash, response.Agent, response.StatusCode, response.ReasonPhrase, request.Speed,
												request.RequestedTimes, Options.RetriedTimes);
											}
											else
											{
												Logger.LogWarning("{SpiderId} retry continuation was not admitted for {RequestUri}, {Hash}; terminalizing request", SpiderId, request.RequestUri, request.Hash);
											}
											return continuation;
										},
										async () =>
										{
											if (!schedulerClosureAttemptedByContinuation) await CloseFailedRequestAsync(request);
											OnRequestError?.Invoke(request, response);
											await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id);
										},
										() => NotifyFailureObserved(failureContext, request, response));
										if (Options.AllowDuplicatedCompletedRequests && disposition != FailureDisposition.RetryWithTimeoutFeedback)
										{
											await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
										}
									}
								}
								catch (OperationCanceledException)
								{
									throw;
								}
								catch (Exception e)
								{
									// Previously any throw here (parsing in HandleResponseAsync, re-queue in
									// AddRequestsAsync, an OnRequestError handler, or a statistics call) skipped the
									// concurrency-slot release below, permanently leaking a slot. After Batch leaks
									// the limiter reached zero and the crawler stalled - a progressive slowdown.
									// The finally now guarantees the slot is freed; logging surfaces the real cause.
									Logger.LogError(e,
										"{SpiderId} error while handling response for {RequestUri}, {Hash}",
										SpiderId, request.RequestUri, request.Hash);
								}
								finally
								{
									//_responseCount++;

									// An in-flight request completed; free a concurrency slot for the next publish.
									ReleaseInFlight();
								}
							}

							break;
						}
					case Messages.Spider.SpeedChanged speedChanged:
						{
							Logger.LogInformation(
								"{SpiderId} received speed change message {speedChange}", SpiderId, speedChanged);

							// Keep Options.Speed in sync so GetSpeed() reflects the new speed even when the
							// change originates from another process (distributed mode).
							Options.Speed = speedChanged.NewSpeed;

							// Wake any throttled wait so the token bucket is recreated at the new speed promptly.
							_speedChangeSignal.Release();
							break;
						}
					default:
						var json = System.Text.Json.JsonSerializer.Serialize(message);
						Logger.LogError(
							"{SpiderId} received error message {json}", SpiderId, json);
						break;
				}
			};

			await _services.MessageQueue.ConsumeAsync(_consumer, stoppingToken);
		}

		private async Task HandleResponseAsync(Request request, Response response, byte[] messageBytes)
		{
			DataFlowContext context = null;
			try
			{
				using var scope = _services.ServiceProvider.CreateScope();
				context = new DataFlowContext(scope.ServiceProvider, Options, request, response)
				{
					MessageBytes = messageBytes
				};

				foreach (var dataFlow in _dataFlows)
				{
					await dataFlow.HandleAsync(context);
				}

				if (context.FollowRequests is { Count: > 0 })
				{
					var count = await AddRequestsAsync(context.FollowRequests);
					await _services.StatisticsClient.IncreaseTotalAsync(SpiderId.Id, count);
				}

				// Add a successful request
				await _services.StatisticsClient.IncreaseSuccessAsync(SpiderId.Id);
				await _services.Scheduler.SuccessAsync(request);
				if (Options.AllowDuplicatedCompletedRequests)
				{
					await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
				}
			}
			// DataFlow can abort the crawler program by throwing ExitException
			catch (ExitException ee)
			{
				Logger.LogError("{SpiderId} exit: {ee}", SpiderId, ee);
				await ExitAsync();
			}
			catch (OperationCanceledException)
			{
				throw;
			}
			catch (Exception e)
			{
				// Data-flow failures use the same continuation/terminal transition as transport
				// and deadline failures, including the terminal callback and feedback path.
				var failedResponse = Response.CreateFailedResponse(e, request);
				var failureContext = CreateFailureContext(request, failedResponse, Options.RetriedTimes,
					failedResponse.FailureKind, nameof(HandleResponseAsync));
				var schedulerClosureAttemptedByContinuation = false;
				var disposition = await ApplyTypedFailureDispositionWithContinuationAsync(
					failureContext,
					async () =>
					{
						var continuation = await ContinueRetryWithOutcomeAsync(request);
						schedulerClosureAttemptedByContinuation = true;
						return continuation;
					},
					async () =>
					{
						if (!schedulerClosureAttemptedByContinuation) await CloseFailedRequestAsync(request);
						OnRequestError?.Invoke(request, failedResponse);
						await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id);
					},
					() => NotifyFailureObserved(failureContext, request, failedResponse));
				if (Options.AllowDuplicatedCompletedRequests && disposition != FailureDisposition.RetryWithTimeoutFeedback)
				{
					await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
				}
				var json = System.Text.Json.JsonSerializer.Serialize(request);
				Logger.LogError("{SpiderId} handle {json} failed: {e}", SpiderId, json, e);
			}
			finally
			{
				ObjectUtilities.DisposeSafely(context);
			}
		}

		/// <summary>
		/// If there is no data parser, it is considered that there is no need for a data parser, and it is passed directly to the memory and returns true.
		/// </summary>
		/// <param name="request"></param>
		/// <returns></returns>
		private bool IsValidRequest(Request request)
		{
			if (_dataParsers == null || _dataParsers.Count == 0)
			{
				return true;
			}

			return _dataParsers.Count > 0 && _dataParsers.Any(x => x.IsValidRequest(request));
		}

		private double GetSpeed()
		{
			return Options.Speed < 0.001 ? 0.001 : Options.Speed > 500 ? 500 : Options.Speed;
		}

		/// <summary>
		/// Waits up to <paramref name="timeout"/> or until a speed change message arrives, whichever comes first.
		/// </summary>
		private async Task<bool> WaitForSpeedChangeAsync(TimeSpan timeout, CancellationToken stoppingToken)
		{
			// Drain any stale signals so we only react to speed changes that happen during this wait.
			while (_speedChangeSignal.CurrentCount > 0 && await _speedChangeSignal.WaitAsync(0, stoppingToken))
			{
			}

			try
			{
				return await _speedChangeSignal.WaitAsync(timeout, stoppingToken);
			}
			catch (OperationCanceledException)
			{
				return false;
			}
		}

		private async Task RunAsync(CancellationToken stoppingToken)
		{
			long ticks;
			try
			{
				Logger.LogInformation("{SpiderId} RunAsync started", SpiderId);
				var sleepTimeLimit = Options.EmptySleepTime * 1000;

				var speed = GetSpeed();
				var bucket = CreateBucket(speed);
				long sleepTime = 0;
				Interlocked.Exchange(ref _inFlightCount, 0);
				var start = DateTime.Now;
				var end = start;

				PrintStatistics(stoppingToken);

				while (!stoppingToken.IsCancellationRequested)
				{
					if (_requestedQueue.Count > Options.RequestedQueueCount)
					{
						sleepTime += 10;

						if (await WaitForContinueAsync(Interlocked.Read(ref sleepTime), sleepTimeLimit, (end - start).TotalSeconds,
								stoppingToken, $"{SpiderId} has too many requests enqueued"))
						{
							continue;
						}

						break;
					}

					if (await HandleTimeoutRequestAsync())
					{
						continue;
					}

					// Dequeue only as many requests as there is free capacity under the current Batch cap.
					var availableSlots = (int)Math.Max(0, (long)Options.Batch - Interlocked.Read(ref _inFlightCount));
					var requests = (await _services.Scheduler.DequeueAsync(availableSlots)).ToArray();

					if (requests.Length > 0)
					{
						Logger.LogInformation("{SpiderId} dequeued {RequestCount} requests from scheduler", SpiderId, requests.Length);

						sleepTime = 0;

						var isSpeedChanged = false;
						// Initialise to the current speed (not 0) so that if the assignment below is skipped
						// (e.g. the for-loop breaks on cancellation before newSpeed = GetSpeed() runs) the
						// post-loop guard sees no change and skips the speed-change handling instead of
						// dividing by a zero speed.
						var newSpeed = speed;
						for (var i = 0; i < requests.Length; i++)
						{
							var request = requests[i];
							request.Speed = speed;
							var host = request.RequestUri.GetComponents(UriComponents.Host, UriFormat.SafeUnescaped);
							_hosts.Add(host);

							ConfigureRequest(request);

							// If there is no Parser that can handle this request, there is no need to download it.
							// https://github.com/dotnetcore/LucasSpider/issues/182
							if (!IsValidRequest(request))
							{
								// Validation runs before the publish gate. A rejected claimed request must still
								// release its exact scheduler duplicate entry; otherwise a later valid generation
								// with the same URI can never be admitted.
								await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
								continue;
							}

							isSpeedChanged = false;
							var throttled = false;
							// Dispatch only when the bucket grants a token. Speed changes are detected
							// level-triggered: the bucket's speed (local 'speed') is compared against the live
							// Options.Speed (GetSpeed()) both before and after each wait. This way a runtime speed
							// change is always picked up and the bucket rebuilt (below), even if the wake signal was
							// missed/drained or the change arrived via a request completion rather than a message.
							// The wake signal is now only a latency optimisation (avoid sleeping the full stale
							// bucket wait); it is no longer required for correctness. A same-valued signal still
							// cannot bypass the bucket wait because the delta check rejects it.
							while (!stoppingToken.IsCancellationRequested && bucket.ShouldThrottle(out var waitTimeMillis))
							{
								// Speed already changed (e.g. the prior completion updated Options.Speed): rebuild
								// the bucket immediately instead of sleeping on the stale rate.
								if (Math.Abs(speed - GetSpeed()) >= 0.002)
								{
									isSpeedChanged = true;
									break;
								}

								throttled = true;
								ticks = DateTime.Now.Ticks;
								Logger.LogDebug(
									"{Ticks} {SpiderId} was throttled for {WaitTimeMillis}ms. current speed is {Speed}, bucket wait time is {BucketWaitTimeMillis}, bucket token count : {TokenCount}",
									ticks, SpiderId, waitTimeMillis.TotalMilliseconds, speed, waitTimeMillis.TotalMilliseconds,
									bucket.CurrentTokenCount);

								await WaitForSpeedChangeAsync(waitTimeMillis, stoppingToken);

								// Re-read the live speed regardless of whether the wait was woken by the signal or
								// timed out; a drained/missed signal must not leave us pinned to the stale bucket.
								if (Math.Abs(speed - GetSpeed()) >= 0.002)
								{
									isSpeedChanged = true;
									break;
								}

								// Timed out (token should now be available) or the speed is effectively unchanged:
								// loop back and let ShouldThrottle decide.
							}

							if (!throttled)
							{
								ticks = DateTime.Now.Ticks;
								Logger.LogDebug(
									"{Ticks} {SpiderId} was not throttled. current speed is {Speed} and bucket token count: {TokenCount}",
									ticks, SpiderId, speed, bucket.CurrentTokenCount + 1);
							}

							if (stoppingToken.IsCancellationRequested)
							{
								break;
							}

							// Cap concurrently in-flight requests to the batch size; wait for an outstanding
							// request to complete (response or timeout) before publishing the next one. Batch is
							// re-read on every check so a runtime change to the cap takes effect immediately.
							while (Interlocked.Read(ref _inFlightCount) >= Math.Max(1, (int)Options.Batch))
							{
								await Task.Delay(5, stoppingToken);
							}

							WaitBeforePublishing(request);

							if (stoppingToken.IsCancellationRequested)
							{
								break;
							}

							if (!IsValidRequest(request))
							{
								// The request may have been revoked while throttling/backing off after the
								// first validation. Terminalize this exact scheduler claim before continuing.
								await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
								continue;
							}

							if (Math.Abs(speed - GetSpeed()) >= 0.002)
							{
								isSpeedChanged = true;
							}

							if (isSpeedChanged)
							{
								newSpeed = GetSpeed();

								// Speed changed during the throttle wait: the bucket never granted a token for this
								// request, so re-queue it (and the rest) and break out so the bucket is recreated
								// at the new speed.
								var notProcess = requests.Skip(i).ToArray();
								Logger.LogInformation("{SpiderId} speed changed from {Speed} to {NewSpeed}, re-queueing hash codes: {NotProcessCount} requests: {NotProcessRequests}", SpiderId, speed, newSpeed, notProcess.Count(), string.Join(", ", notProcess.Select(r => r.Hash)));
								await ReconcileUnpublishedBatchAsync(notProcess);
								break;
							}

							if (!TryBeginRequestPublish(request))
							{
								// A publish gate can reject a request after it has been claimed from a distinct
								// scheduler. Reset this exact scheduler version before continuing so the
								// duplicate remover cannot strand the URI. Built-in priority schedulers only
								// reset when the claimed SchedulerVersion still matches, preserving a successor.
								await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
								continue;
							}

							var published = false;
							var inFlightAcquired = false;
							var callerOwnsSlot = true;
							try
							{
								Interlocked.Increment(ref _inFlightCount);
								inFlightAcquired = true;

								var publishOutcome = await PublishRequestMessagesWithOutcomeAsync(request);
								if (publishOutcome != PublishOutcome.Published)
								{
									callerOwnsSlot = publishOutcome != PublishOutcome.CompletionOwnsSlot;
									var firstUnpublished = publishOutcome == PublishOutcome.CompletionOwnsSlot ? i + 1 : i;
									await ReconcileUnpublishedBatchAsync(requests.Skip(firstUnpublished));
									Logger.LogError("Exit by publish request message failed");
									break;
								}

								published = true;
								OnRequestPublished(request);
							}
							finally
							{
								if (!published && inFlightAcquired && callerOwnsSlot)
								{
									ReleaseInFlight();
								}

								CompleteRequestPublish(request, published);
							}

							ticks = DateTime.Now.Ticks;
							Logger.LogInformation("{Ticks} {SpiderId} published request {RequestUri}, {Hash} to topic {topic}", ticks, SpiderId,
								request.RequestUri, request.Hash, request.Downloader);
							//_lastRequestTime = DateTime.Now;
						}

						// If the speed is changed, the bucket needs to be recreated
						if (!isSpeedChanged || Math.Abs(speed - newSpeed) < 0.002)
						{
							continue;
						}

						var oldSpeed = speed;
						speed = newSpeed;

						if (oldSpeed > speed && // speed reduced
							speed >= 0.001 && // defensive: never divide by a zero/near-zero speed
							bucket.ShouldThrottle(out var speedChangeWaitTimeMillis))
						{
							var waitTime = 1000.0 / speed - speedChangeWaitTimeMillis.TotalMilliseconds;
							if (waitTime > 0)
							{
								await WaitForSpeedReductionAsync(TimeSpan.FromMilliseconds(waitTime), stoppingToken);
								ticks = DateTime.Now.Ticks;
								Logger.LogDebug(
									"{Ticks} speed changed so {SpiderId} was throttled for {WaitTimeMillis}ms. old speed is {OldSpeed} and new speed is {Speed}",
									ticks, SpiderId, waitTime, oldSpeed, speed);
							}
						}

						bucket = CreateBucket(speed);

						ticks = DateTime.Now.Ticks;

						Logger.LogInformation("{Ticks} {SpiderId} speed changed from {oldSpeed} to {speed}", ticks, SpiderId, oldSpeed, speed);

						end = DateTime.Now;
					}
					else
					{
						// Complete only when nothing is still in flight; this is independent of the current
						// Batch value, so a runtime change to the cap cannot wedge the completion check.
						if (Interlocked.Read(ref _inFlightCount) != 0)
						{
							await WaitForInFlightAsync(stoppingToken);
							continue;
						}

						OnSchedulerEmpty?.Invoke();
						sleepTime += 10;

						if (await WaitForContinueAsync(Interlocked.Read(ref sleepTime), sleepTimeLimit, (end - start).TotalSeconds, stoppingToken))
						{
							continue;
						}

						if (_services.Scheduler is IEmptyScheduler emptyScheduler
							? emptyScheduler.IsEmpty()
							: await _services.Scheduler.GetTotalAsync() == 0)
						{
							break;
						}
					}
				}
			}
			catch (OperationCanceledException)
			{
				throw;
			}
			catch (Exception e)
			{
				ticks = DateTime.Now.Ticks;
				Logger.LogError("{Ticks} {SpiderId} exited with exception: {e}", ticks, SpiderId, e);
			}
			finally
			{
				await ExitAsync();
			}
		}

		protected virtual void WaitBeforePublishing(Request request)
		{
		}

		internal static bool IsRetryableFailure(HttpStatusCode statusCode) =>
			statusCode is (HttpStatusCode)ExtraHttpStatusCode.ConnectionError or (HttpStatusCode)ExtraHttpStatusCode.Timeout;

		internal enum FailureDisposition
		{
			RetryWithTimeoutFeedback,
			RetrySuppressed,
			TerminalTimeout,
			TerminalError
		}

		private enum RetryContinuationOutcome
		{
			Admitted,
			Exhausted,
			NotAdmitted
		}

		private enum SchedulerClosureOutcome
		{
			Closed,
			Failed
		}

		private enum PublishOutcome
		{
			Published,
			RegistrationRejected,
			RollbackOwnsSlot,
			CompletionOwnsSlot
		}

		private async Task ReconcileUnpublishedBatchAsync(IEnumerable<Request> requests)
		{
			foreach (var request in requests)
			{
				try
				{
					if (await _services.Scheduler.EnqueueContinuationAsync([request]) == 1)
					{
						continue;
					}
				}
				catch (OperationCanceledException)
				{
					throw;
				}
				catch (Exception exception)
				{
					Logger.LogError(exception, "{SpiderId} could not continue unpublished batch request {RequestUri}, {Hash}; terminalizing request", SpiderId, request.RequestUri, request.Hash);
				}

				await CloseFailedRequestAsync(request);
				await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id);
				Logger.LogWarning("{SpiderId} terminalized unpublished batch request {RequestUri}, {Hash}", SpiderId, request.RequestUri, request.Hash);
			}
		}

		private async Task<FailureDisposition> ApplyTypedFailureDispositionWithContinuationAsync(
			RequestFailureContext context,
			Func<Task<RetryContinuationOutcome>> requeueAsync,
			Func<Task> recordTerminalFailureAsync,
			Func<FailureFeedbackDecision> observeFailure)
		{
			if (context.RetryEligible)
			{
				var decision = observeFailure();
				if (decision == FailureFeedbackDecision.ContinueRetry)
				{
					if (await requeueAsync() == RetryContinuationOutcome.Admitted)
					{
						return FailureDisposition.RetryWithTimeoutFeedback;
					}

					await recordTerminalFailureAsync();
					return context.StatusCode == (HttpStatusCode)ExtraHttpStatusCode.Timeout
						? FailureDisposition.TerminalTimeout
						: FailureDisposition.TerminalError;
				}

				Logger.LogInformation(
					"{SpiderId} suppressed retry for {RequestUri}; circuit decision {CircuitDecision}, failure {FailureKind}, attempt {AttemptNumber}",
					SpiderId, context.RequestUri, decision, context.FailureKind, context.AttemptNumber);

				return FailureDisposition.RetrySuppressed;
			}

			// Preserve the actual exhausted failure before breaker feedback can synthesize results for other work.
			await recordTerminalFailureAsync();
			observeFailure();

			return context.StatusCode == (HttpStatusCode)ExtraHttpStatusCode.Timeout
				? FailureDisposition.TerminalTimeout
				: FailureDisposition.TerminalError;
		}

		private FailureFeedbackDecision NotifyFailureObserved(
			RequestFailureContext context,
			Request request,
			Response response)
		{
			var decision = OnFailureObserved(context, response);

			if (context.FailureKind is RequestFailureKind.Timeout or RequestFailureKind.QueueDeadline)
			{
				OnRequestTimeout?.Invoke([request]);
			}

			Logger.LogInformation(
				"{SpiderId} observed failure {FailureKind} status {StatusCode} for {RequestUri}; retry eligible {RetryEligible}, decision {RetryDecision}",
				SpiderId, context.FailureKind, (int)context.StatusCode, context.RequestUri,
				context.RetryEligible, decision);

			return decision;
		}

		private static RequestFailureContext CreateFailureContext(
			Request request,
			Response response,
			int retriedTimes,
			RequestFailureKind failureKind,
			string source)
		{
			var retryEligible = IsRetryableFailure(response.StatusCode) && request.RequestedTimes < retriedTimes;
			var normalizedKind = failureKind;

			if (normalizedKind == RequestFailureKind.None || normalizedKind == RequestFailureKind.Unknown)
			{
				normalizedKind = response.StatusCode == (HttpStatusCode)ExtraHttpStatusCode.Timeout
					? RequestFailureKind.Timeout
					: response.StatusCode == (HttpStatusCode)ExtraHttpStatusCode.ConnectionError
						? RequestFailureKind.Connection
						: RequestFailureKind.Unknown;
			}

			var reason = response.ReasonPhrase ?? string.Empty;
			if (reason.Length > 256)
			{
				reason = reason.Substring(0, 256);
			}

			return new RequestFailureContext
			{
				RequestUri = request.RequestUri,
				NormalizedHost = HostKey.Normalize(request.RequestUri),
				StatusCode = response.StatusCode,
				FailureKind = normalizedKind,
				Reason = reason,
				AttemptNumber = Math.Max(1, request.AttemptNumber),
				RetryEligible = retryEligible,
				Elapsed = response.Elapsed,
				CorrelationId = request.CorrelationId,
				AttemptId = request.AttemptId,
				RequestHash = request.Hash,
				Source = source,
				ConfiguredTimeoutMs = request.Timeout
			};
		}

		internal static async Task<FailureDisposition> ApplyFailureDispositionAsync(
			HttpStatusCode statusCode,
			int requestedTimes,
			int retriedTimes,
			Func<Task> requeueAsync,
			Func<Task> recordTerminalFailureAsync,
			Action notifyTimeout,
			Action notifyError)
		{
			var disposition = IsRetryableFailure(statusCode) && requestedTimes < retriedTimes
				? FailureDisposition.RetryWithTimeoutFeedback
				: statusCode == (HttpStatusCode)ExtraHttpStatusCode.Timeout
					? FailureDisposition.TerminalTimeout
					: FailureDisposition.TerminalError;

			switch (disposition)
			{
				case FailureDisposition.RetryWithTimeoutFeedback:
					await requeueAsync();
					notifyTimeout();
					break;
				case FailureDisposition.TerminalTimeout:
					await recordTerminalFailureAsync();
					notifyTimeout();
					break;
				case FailureDisposition.TerminalError:
					await recordTerminalFailureAsync();
					notifyError();
					break;
				default:
					throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null);
			}

			return disposition;
		}

		/// <summary>
		/// Frees an in-flight slot, guarding against underflow if a completion path ever fires more than once
		/// (e.g. a duplicate response delivery racing a timeout).
		/// </summary>
		private void ReleaseInFlight()
		{
			while (true)
			{
				BeforeInFlightReleaseCompare?.Invoke();
				var current = Interlocked.Read(ref _inFlightCount);
				if (current <= 0) return;
				if (Interlocked.CompareExchange(ref _inFlightCount, current - 1, current) == current) return;
			}
		}

		// Compatibility seam retained for existing subclasses/tests that supply a fire-and-forget requeue.
		// Production paths use the structured continuation overload above.
		private async Task<FailureDisposition> ApplyTypedFailureDispositionAsync(
			RequestFailureContext context,
			Func<Task> requeueAsync,
			Func<Task> recordTerminalFailureAsync,
			Func<FailureFeedbackDecision> observeFailure)
		{
			if (context.RetryEligible)
			{
				var decision = observeFailure();
				if (decision == FailureFeedbackDecision.ContinueRetry)
				{
					await requeueAsync();
					return FailureDisposition.RetryWithTimeoutFeedback;
				}
				return FailureDisposition.RetrySuppressed;
			}

			await recordTerminalFailureAsync();
			observeFailure();
			return context.StatusCode == (HttpStatusCode)ExtraHttpStatusCode.Timeout
				? FailureDisposition.TerminalTimeout : FailureDisposition.TerminalError;
		}

		private async Task<RetryContinuationOutcome> ContinueRetryWithOutcomeAsync(Request request)
		{
			request.RequestedTimes++;
			var closureOutcome = await CloseFailedRequestAsync(request);
			if (closureOutcome != SchedulerClosureOutcome.Closed)
			{
				return RetryContinuationOutcome.NotAdmitted;
			}

			try
			{
				if (request.RequestedTimes > Options.RetriedTimes)
				{
					return RetryContinuationOutcome.Exhausted;
				}

				var admitted = await _services.Scheduler.EnqueueContinuationAsync(new[] { request });
				if (admitted == 1) return RetryContinuationOutcome.Admitted;

				Logger.LogWarning("{SpiderId} retry continuation was not admitted for {RequestUri}, {Hash}, scheduler version {SchedulerVersion}", SpiderId, request.RequestUri, request.Hash, request.SchedulerVersion);
				return RetryContinuationOutcome.NotAdmitted;
			}
			catch (OperationCanceledException)
			{
				throw;
			}
			catch (Exception exception)
			{
				Logger.LogError(exception,
					"{SpiderId} retry lifecycle transition failed for {RequestUri}, {Hash}, scheduler version {SchedulerVersion}",
					SpiderId, request.RequestUri, request.Hash, request.SchedulerVersion);
				return RetryContinuationOutcome.NotAdmitted;
			}
		}

		private async Task<SchedulerClosureOutcome> CloseFailedRequestAsync(Request request)
		{
			try
			{
				await _services.Scheduler.FailAsync(request);
				return SchedulerClosureOutcome.Closed;
			}
			catch (OperationCanceledException)
			{
				throw;
			}
			catch (Exception exception)
			{
				Logger.LogError(exception, "{SpiderId} scheduler failure closure failed for {RequestUri}, {Hash}, scheduler version {SchedulerVersion}", SpiderId, request.RequestUri, request.Hash, request.SchedulerVersion);
				return SchedulerClosureOutcome.Failed;
			}
		}

		private async Task<bool> ContinueRetryAsync(Request request)
		{
			var outcome = await ContinueRetryWithOutcomeAsync(request);
			if (outcome != RetryContinuationOutcome.Admitted)
			{
				await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id);
			}
			return outcome == RetryContinuationOutcome.Admitted;
		}


		// private bool DownloadsRemaining()
		// {
		// 	// From the moment of the last request, wait for the timeout period per each remaining request
		// 	// plus 15 seconds per unique host that is needed for DNS lookup to make sure we have breath time for the DNS lookup.
		// 	// See the documentation for more information: https://learn.microsoft.com/en-us/dotnet/api/system.net.http.httpclient.timeout?view=net-8.0#remarks
		// 	// Note: This big timeout practically never happens since the requests start timing out eventually, but it will prevent the spider from exiting too early and living forever
		// 	var timeout = (15000 * _hosts.Count) + (Options.DefaultTimeout * Math.Max(1, _requestsCount - _responseCount));
		//
		// 	var timeoutPeriodPassed = _lastRequestTime.HasValue && (DateTime.Now - _lastRequestTime.Value).TotalMilliseconds > timeout;
		//
		// 	var allResponsesReceived = _responseCount >= _requestsCount;
		//
		// 	var downloadsCompleted = allResponsesReceived || timeoutPeriodPassed;
		//
		// 	return !downloadsCompleted;
		// }

		private async Task<bool> HandleTimeoutRequestAsync()
		{
			var timeoutRequests = _requestedQueue.GetAllTimeoutList();
			if (timeoutRequests.Length <= 0)
			{
				return false;
			}

			foreach (var request in timeoutRequests)
			{
				try
				{
					Response response = Response.CreateFailedResponse(
						ResponseReasonPhraseConstants.ConnectionTimedOut,
						request,
						RequestFailureKind.QueueDeadline);
					response.Elapsed = GetLocalAttemptElapsed(request.AttemptStartedTimestamp);
					var failureContext = CreateFailureContext(
						request,
						response,
						Options.RetriedTimes,
						RequestFailureKind.QueueDeadline,
						nameof(RequestedQueue));

					Logger.LogWarning(
						"{SpiderId} request {RequestUri}, {Hash} reached queue deadline after {ElapsedMs}ms (configured {ConfiguredTimeoutMs}ms)",
						SpiderId, request.RequestUri, request.Hash, response.Elapsed.TotalMilliseconds, request.Timeout);

					var schedulerClosureAttemptedByContinuation = false;
					var disposition = await ApplyTypedFailureDispositionWithContinuationAsync(
						failureContext,
						async () =>
						{
							var continuation = await ContinueRetryWithOutcomeAsync(request);
							schedulerClosureAttemptedByContinuation = true;
							return continuation;
						},
						async () =>
						{
							if (!schedulerClosureAttemptedByContinuation) await CloseFailedRequestAsync(request);
							OnRequestError?.Invoke(request, response);
							await _services.StatisticsClient.IncreaseFailureAsync(SpiderId.Id);
						},
						() => NotifyFailureObserved(failureContext, request, response));

					if (Options.AllowDuplicatedCompletedRequests && disposition != FailureDisposition.RetryWithTimeoutFeedback)
					{
						await _services.Scheduler.ResetDuplicateCheckForRequestAsync(request);
					}
				}
				finally
				{
					ReleaseInFlight();
				}
			}

			return true;
		}

		private async Task<bool> WaitForContinueAsync(long sleepTime, long sleepTimeLimit, double totalSeconds,
			CancellationToken stoppingToken, string waitMessage = null)
		{
			if (sleepTime > sleepTimeLimit)
			{
				Logger.LogInformation("{SpiderId} exit: {Seconds} seconds", SpiderId, (int)totalSeconds);
				return false;
			}

			if (!string.IsNullOrWhiteSpace(waitMessage))
			{
				Logger.LogInformation("{SpiderId} exit: {Seconds} seconds, {WaitMessage}", SpiderId, (int)totalSeconds, waitMessage);
			}

			await Task.Delay(10, stoppingToken);
			return true;
		}

		private Task WaitForInFlightAsync(CancellationToken stoppingToken) =>
			WaitForInFlightOverride?.Invoke(stoppingToken) ?? Task.Delay(10, stoppingToken);

		private static Task WaitForSpeedReductionAsync(TimeSpan waitTime, CancellationToken stoppingToken) =>
			Task.Delay(waitTime, stoppingToken);

		private static TimeSpan GetLocalAttemptElapsed(long startedTimestamp)
		{
			if (startedTimestamp <= 0)
			{
				return TimeSpan.Zero;
			}

			var elapsedTicks = Math.Max(0, Stopwatch.GetTimestamp() - startedTimestamp);
			return TimeSpan.FromSeconds(elapsedTicks / (double)Stopwatch.Frequency);
		}

		private void PrintStatistics(CancellationToken stoppingToken)
		{
			if (!IsDistributed)
			{
				Task.Factory.StartNew(async () =>
				{
					while (!stoppingToken.IsCancellationRequested)
					{
						await Task.Delay(5000, stoppingToken);
						await _services.StatisticsClient.PrintAsync(SpiderId.Id);
					}
				}, stoppingToken).ConfigureAwait(false).GetAwaiter();
			}
		}

		private async Task ExitAsync()
		{
			await _services.StatisticsClient.ExitAsync(SpiderId.Id);
			_services.ApplicationLifetime.StopApplication();
		}

		private TokenBucket CreateBucket(double speedPagePerSec)
		{
			var refillTime = GetBucketRefillMilliseconds(speedPagePerSec);
			Logger.LogInformation("{SpiderId} create bucket with speed {Speed} page/s, which means one request per {RefillTime} ms", SpiderId,
				speedPagePerSec, refillTime);
			return new FixedTokenBucket(1, 1, refillTime);
		}

		private static int GetBucketRefillMilliseconds(double speedPagePerSec)
		{
			return Math.Max(1, (int)Math.Ceiling(1000.0 / speedPagePerSec));
		}

		private async Task<PublishOutcome> PublishRequestMessagesWithOutcomeAsync(params Request[] requests)
		{
			if (requests.Length > 0)
			{
				foreach (var request in requests)
				{
					request.CorrelationId = request.CorrelationId == Guid.Empty ? Guid.NewGuid() : request.CorrelationId;
					request.AttemptId = Guid.NewGuid();
					request.AttemptNumber = Math.Max(1, request.RequestedTimes + 1);
					request.AttemptStartedUtc = DateTime.UtcNow;
					request.AttemptDeadlineUtc = DateTimeOffset.UtcNow.AddMilliseconds(request.Timeout);
					request.AttemptStartedTimestamp = Stopwatch.GetTimestamp();
					request.AttemptDeadlineTimestamp = request.AttemptStartedTimestamp + (long)(Stopwatch.Frequency * (request.Timeout / 1000d));
					Logger.LogInformation(
						"{MethodName} {SpiderId} publishing request: {RequestUri}, {Hash}, correlation {CorrelationId}, attempt {AttemptId}/{AttemptNumber} with speed {Speed} to topic {topic}",
						"PublishRequestMessagesAsync",
						SpiderId, request.RequestUri, request.Hash, request.CorrelationId, request.AttemptId,
						request.AttemptNumber, request.Speed, request.Downloader);
					string topic;
					request.Timestamp = DateTimeOffset.Now.ToUnixTimeMilliseconds();
					if (string.IsNullOrWhiteSpace(request.Agent))
					{
						topic = string.IsNullOrEmpty(request.Downloader)
							? Downloaders.HttpClient
							: request.Downloader;
					}
					else
					{
						switch (request.Policy)
						{
							// Non-initial requests use the old downloader if they are in chain mode
							case RequestPolicy.Chained:
								{
									topic = $"{request.Agent}";
									break;
								}
							case RequestPolicy.Random:
								{
									topic = string.IsNullOrEmpty(request.Downloader)
										? Downloaders.HttpClient
										: request.Downloader;
									break;
								}
							default:
								{
									throw new ApplicationException($"Not supported policy: {request.Policy}");
								}
						}
					}

					if (_registerActiveRequest(request))
					{
						//_requestsCount++;

						Logger.LogInformation(
							"{MethodName} {SpiderId} enqueuing request: {RequestUri}, {Hash} with speed {Speed} to topic {topic}",
							"PublishRequestMessagesAsync",
							SpiderId, request.RequestUri, request.Hash, request.Speed, topic);
						try
						{
							await _services.MessageQueue.PublishAsBytesAsync(topic, request);
						}
						catch
						{
							// The response/deadline path may have won already; exact removal
							// makes rollback conditional and therefore cannot remove a successor.
							return _requestedQueue.Dequeue(request.AttemptId, request.Hash) != null
								? PublishOutcome.RollbackOwnsSlot
								: PublishOutcome.CompletionOwnsSlot;
						}
					}
					else
					{
						Logger.LogWarning(
							"{MethodName} {SpiderId} enqueuing request: {RequestUri}, {Hash} failed", "PublishRequestMessagesAsync", SpiderId, request.RequestUri, request.Hash);
						return PublishOutcome.RegistrationRejected;
					}
				}
			}

			return PublishOutcome.Published;
		}

		private async Task<bool> PublishRequestMessagesAsync(params Request[] requests) =>
			await PublishRequestMessagesWithOutcomeAsync(requests) == PublishOutcome.Published;

		protected async Task LoadRequestFromSuppliers(CancellationToken stoppingToken)
		{
			// Add request via provisioning interface
			foreach (var requestSupplier in _requestSuppliers)
			{
				foreach (var request in await requestSupplier.GetAllListAsync(stoppingToken))
				{
					await AddRequestsAsync(request);
				}

				Logger.LogInformation(
					"{SpiderId} loaded request from {Name} {Index}/{Count}",
					SpiderId, requestSupplier.GetType().Name, _requestSuppliers.IndexOf(requestSupplier), _requestSuppliers.Count);
			}
		}

		private async Task InitializeDataFlowsAsync()
		{
			if (_dataFlows.Count == 0)
			{
				Logger.LogWarning("{SpiderId} has no dataFlow", SpiderId);
			}
			else
			{
				var dataFlowInfo = string.Join(" -> ", _dataFlows.Select(x => x.GetType().Name));
				Logger.LogInformation("{SpiderId} DataFlows: {dataFlowInfo}", SpiderId, dataFlowInfo);
				foreach (var dataFlow in _dataFlows)
				{
					dataFlow.SetLogger(Logger);
					try
					{
						await dataFlow.InitializeAsync();
						if (dataFlow is DataParser dataParser)
						{
							_dataParsers.Add(dataParser);
						}
					}
					catch (Exception e)
					{
						Logger.LogError(
							"{SpiderId} initializing dataFlow {Name} failed: {e}", SpiderId, dataFlow.GetType().Name, e);
						_services.ApplicationLifetime.StopApplication();
					}
				}
			}
		}

		public override void Dispose()
		{
			ObjectUtilities.DisposeSafelyAndLog(Logger, _requestedQueue);
			ObjectUtilities.DisposeSafelyAndLog(Logger, _dataFlows);
			ObjectUtilities.DisposeSafelyAndLog(Logger, _services);
			ObjectUtilities.DisposeSafelyAndLog(Logger, _speedChangeSignal);

			base.Dispose();

			GC.Collect();
		}
	}
}
