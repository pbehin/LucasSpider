using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Mime;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using LucasSpider.Extensions;
using LucasSpider.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Playwright;

namespace LucasSpider.Downloader
{
	public class PlaywrightDownloader(IBrowser browser, IOptions<DownloaderOptions> options, ILogger<PlaywrightDownloader> logger) : IDownloader, IDisposable
	{
		private readonly PlaywrightContextPool _contexts = new(browser, options.Value);

		public async Task<Response> DownloadAsync(Request request)
		{
			var trackingId = request.AttemptId != Guid.Empty ? request.AttemptId : Guid.NewGuid();
			var url = request.RequestUri.AbsoluteUri;
			var totalStopwatch = Stopwatch.StartNew();
			PlaywrightContextPool.ContextLease lease = null;
			IPage page = null;
			EventHandler<IRequest> onRequest = null;
			EventHandler<IRequest> onRequestFinished = null;
			EventHandler<IRequest> onRequestFailed = null;
			TimeSpan contextAcquire;
			TimeSpan navigation;
			TimeSpan serialization;
			var pageClose = TimeSpan.Zero;
			Response response;
			List<RedirectResponse> redirects;

			try
			{
				logger.LogWithProperties(l => l.LogDebug("{Downloader} for {SpiderId} requesting {RequestUri}",
						nameof(PlaywrightDownloader), request.Owner, url),
					("Hash", request.Hash), ("Url", url), ("ServiceEventName", "Downloader"),
					("ServiceEventType", "RequestSent"), ("CorrelationId", request.CorrelationId),
					("AttemptId", request.AttemptId), ("AttemptNumber", request.AttemptNumber),
					("NormalizedHost", HostKey.Normalize(request.RequestUri)), ("TrackingId", trackingId));

				var contextStopwatch = Stopwatch.StartNew();
				lease = await _contexts.RentAsync(request.RequestUri, request.Headers.UserAgent, RemainingAttemptMilliseconds(request), request.Owner, request.AttemptDeadlineTimestamp).ConfigureAwait(false);
				contextStopwatch.Stop();
				contextAcquire = contextStopwatch.Elapsed;

				page = await AwaitPageWithinDeadline(lease.Context.NewPageAsync(), request).ConfigureAwait(false);
				var pendingRequests = new ConcurrentDictionary<IRequest, DateTimeOffset>();
				var startedDuringReadiness = 0;
				var finishedDuringReadiness = 0;
				var failedDuringReadiness = 0;
				var readinessTracking = false;
				onRequest = (_, currentRequest) =>
				{
					pendingRequests[currentRequest] = DateTimeOffset.UtcNow;
					if (readinessTracking) Interlocked.Increment(ref startedDuringReadiness);
				};
				onRequestFinished = (_, currentRequest) =>
				{
					DateTimeOffset ignored; pendingRequests.TryRemove(currentRequest, out ignored);
					if (readinessTracking) Interlocked.Increment(ref finishedDuringReadiness);
				};
				onRequestFailed = (_, currentRequest) =>
				{
					DateTimeOffset ignored; pendingRequests.TryRemove(currentRequest, out ignored);
					if (readinessTracking) Interlocked.Increment(ref failedDuringReadiness);
				};
				page.Request += onRequest;
				page.RequestFinished += onRequestFinished;
				page.RequestFailed += onRequestFailed;

				var navigationStopwatch = Stopwatch.StartNew();
				var document = await page.GotoAsync(url, new PageGotoOptions { WaitUntil = WaitUntilState.Commit, Timeout = RemainingAttemptMilliseconds(request) }).ConfigureAwait(false);
				navigationStopwatch.Stop();
				navigation = navigationStopwatch.Elapsed;

				await page.WaitForLoadStateAsync(LoadState.Load, new PageWaitForLoadStateOptions { Timeout = RemainingAttemptMilliseconds(request) }).ConfigureAwait(false);
				var readinessBudget = Math.Max(1, Math.Min(options.Value.PostLoadReadinessTimeoutMilliseconds, RemainingAttemptMilliseconds(request)));
				var readinessStopwatch = Stopwatch.StartNew();
				readinessTracking = true;
				if (options.Value.PostLoadReadinessMode == PostLoadReadinessMode.Strict)
				{
					await page.WaitForLoadStateAsync(LoadState.NetworkIdle, new PageWaitForLoadStateOptions { Timeout = readinessBudget }).ConfigureAwait(false);
				}
				else if (options.Value.PostLoadReadinessMode == PostLoadReadinessMode.ContentStable)
				{
					var sampleDelay = Math.Max(1, options.Value.ContentFingerprintSampleMilliseconds);
					string? previous = null;
					var stableFor = TimeSpan.Zero;
					while (readinessStopwatch.ElapsedMilliseconds < readinessBudget)
					{
						var html = await AwaitWithinDeadline(page.ContentAsync(), request).ConfigureAwait(false);
						var usable = IsUsableDocument(html, options.Value.MinimumUsableDocumentCharacters);
						var fingerprint = usable ? CreateContentFingerprint(html) : null;
						if (usable && string.Equals(previous, fingerprint, StringComparison.Ordinal)) stableFor += TimeSpan.FromMilliseconds(sampleDelay); else stableFor = TimeSpan.Zero;
						previous = fingerprint;
						if (usable && stableFor >= TimeSpan.FromMilliseconds(options.Value.ContentStabilityMilliseconds)) break;
						await Task.Delay(Math.Min(sampleDelay, Math.Max(1, readinessBudget - (int)readinessStopwatch.ElapsedMilliseconds))).ConfigureAwait(false);
					}
					var finalHtml = await AwaitWithinDeadline(page.ContentAsync(), request).ConfigureAwait(false);
					if (!IsUsableDocument(finalHtml, options.Value.MinimumUsableDocumentCharacters)) throw new TimeoutException("ReadinessTimeout: usable document was not available after Load.");
					if (stableFor < TimeSpan.FromMilliseconds(options.Value.ContentStabilityMilliseconds))
					{
						var byType = pendingRequests.Keys.GroupBy(x => SafeCategory(x.ResourceType)).Select(x => $"{x.Key}:{x.Count()}").Take(10).ToArray();
						var samples = pendingRequests.OrderBy(x => x.Value).Take(10).Select(x => SafeRequestSample(x.Key, DateTimeOffset.UtcNow - x.Value)).ToArray();
						logger.LogWithProperties(l => l.LogInformation("{Downloader} completed usable Load without NetworkIdle", nameof(PlaywrightDownloader)),
							("ServiceEventName", "BrowserReadinessTimeout"), ("ReadinessOutcome", "LoadedWithoutNetworkIdle"), ("ReadinessMode", options.Value.PostLoadReadinessMode.ToString()),
							("AttemptId", request.AttemptId), ("CorrelationId", request.CorrelationId), ("NormalizedHost", HostKey.Normalize(request.RequestUri)),
							("PendingRequestCount", pendingRequests.Count), ("PendingResourceTypes", byType), ("PendingSamples", samples),
							("ReadinessElapsedMs", readinessStopwatch.Elapsed.TotalMilliseconds), ("StartedDuringReadiness", startedDuringReadiness), ("FinishedDuringReadiness", finishedDuringReadiness), ("FailedDuringReadiness", failedDuringReadiness));
					}
				}

				// Every readiness mode requires a usable document; LoadOnly and Strict only change the wait condition.
				var validatedHtml = await AwaitWithinDeadline(page.ContentAsync(), request).ConfigureAwait(false);
				if (!IsUsableDocument(validatedHtml, options.Value.MinimumUsableDocumentCharacters))
				{
					throw new TimeoutException("ReadinessTimeout: usable document was not available after Load.");
				}
				readinessTracking = false;
				if (document == null)
				{
					var failedResponse = Response.CreateFailedResponse(
						ResponseReasonPhraseConstants.NoResponse,
						request,
						RequestFailureKind.BrowserNoResponse);
					failedResponse.Elapsed = totalStopwatch.Elapsed;
					logger.LogWithProperties(l => l.LogWarning("{Downloader} for {SpiderId} got no response for {RequestUri} with {StatusCode}",
							nameof(PlaywrightDownloader), request.Owner, url, failedResponse.StatusCode),
						("Hash", request.Hash), ("Url", url), ("ServiceEventName", "Downloader"),
						("ServiceEventType", "NoResponse"), ("CorrelationId", request.CorrelationId),
						("AttemptId", request.AttemptId), ("AttemptNumber", request.AttemptNumber),
						("NormalizedHost", HostKey.Normalize(request.RequestUri)),
						("FailureKind", failedResponse.FailureKind), ("ElapsedMs", failedResponse.Elapsed.TotalMilliseconds),
						("TrackingId", trackingId));
					return failedResponse;
				}

				redirects = (await AwaitWithinDeadline(GetRedirectsAsync(document), request).ConfigureAwait(false)).ToList();
				var serializationStopwatch = Stopwatch.StartNew();
				var httpResponse = await AwaitWithinDeadline(ConvertIResponseToHttpResponse(document, page, options.Value.RenderShadowRoots), request).ConfigureAwait(false);
				serializationStopwatch.Stop();
				serialization = serializationStopwatch.Elapsed;

				response = await AwaitWithinDeadline(httpResponse.ToResponseAsync(), request).ConfigureAwait(false);
				response.RequestHash = request.Hash;
				response.Version = httpResponse.Version;
				response.Redirects = options.Value.TrackRedirects ? redirects : [];
				response.TimeToHeaders = TimeSpan.FromMilliseconds(document.Request.Timing.ResponseStart);
				response.TargetUrl = new Uri(document.Url);
				response.AttachRequestContext(request);
			}
			catch (Exception exception)
			{
				if (exception is TimeoutException && lease is not null)
				{
					lease.MarkUnhealthy();
					logger.LogWarning("{Downloader} quarantined browser context after attempt timeout", nameof(PlaywrightDownloader));
				}
				var failedResponse = Response.CreateFailedResponse(exception, request);
				failedResponse.Elapsed = totalStopwatch.Elapsed;
				var expectedTransient = exception is OperationCanceledException
				                        || (exception is PlaywrightException &&
				                            (exception.Message.Contains("has been closed", StringComparison.OrdinalIgnoreCase)
				                             || exception.Message.Contains("net::ERR_ABORTED", StringComparison.OrdinalIgnoreCase)
				                             || exception.Message.Contains("disposeBrowserContext", StringComparison.OrdinalIgnoreCase)));

				logger.LogWithProperties(l =>
					{
						const string message = "{Downloader} for {SpiderId} failed for {RequestUri} with status code: {StatusCode} speed {Speed}ms ";
						if (expectedTransient)
						{
							l.LogWarning(exception, message, nameof(PlaywrightDownloader), request.Owner, request.RequestUri,
								failedResponse.StatusCode, request.Speed);
						}
						else
						{
							l.LogError(exception, message, nameof(PlaywrightDownloader), request.Owner, request.RequestUri, failedResponse.StatusCode,
								request.Speed);
						}
					},
					("Hash", request.Hash), ("Url", request.RequestUri?.AbsoluteUri), ("OriginalUrl", request.RequestUri?.AbsoluteUri),
					("ServiceEventName", "Downloader"), ("ServiceEventType", "FailedResponse"),
					("CorrelationId", request.CorrelationId), ("AttemptId", request.AttemptId),
					("AttemptNumber", request.AttemptNumber), ("NormalizedHost", HostKey.Normalize(request.RequestUri)),
					("FailureKind", failedResponse.FailureKind), ("ConfiguredTimeoutMs", request.Timeout),
					("ElapsedMs", failedResponse.Elapsed.TotalMilliseconds), ("TrackingId", trackingId));
				return failedResponse;
			}
			finally
			{
				if (page != null)
				{
					if (onRequest != null) page.Request -= onRequest;
					if (onRequestFinished != null) page.RequestFinished -= onRequestFinished;
					if (onRequestFailed != null) page.RequestFailed -= onRequestFailed;
					var pageCloseStopwatch = Stopwatch.StartNew();
					try { await AwaitWithinDeadline(page.CloseAsync(), request).ConfigureAwait(false); }
					catch (Exception cleanupError)
					{
						logger.LogWarning(cleanupError, "{Downloader} page cleanup failed without changing attempt outcome", nameof(PlaywrightDownloader));
					}

					pageCloseStopwatch.Stop();
					pageClose = pageCloseStopwatch.Elapsed;
				}

				if (lease != null)
				{
					try { await AwaitWithinDeadline(lease.ReturnAsync(request.AttemptDeadlineTimestamp), request).ConfigureAwait(false); }
					catch (Exception cleanupError)
					{
						logger.LogWarning(cleanupError, "{Downloader} context lease cleanup failed without changing attempt outcome", nameof(PlaywrightDownloader));
					}
				}
			}

			totalStopwatch.Stop();
			response.Elapsed = totalStopwatch.Elapsed;
			logger.LogWithProperties(l => l.LogInformation("{Downloader} for {SpiderId} received {RequestUri} with {StatusCode}",
					nameof(PlaywrightDownloader), request.Owner, url, response.StatusCode),
				("Hash", request.Hash), ("Url", url), ("ServiceEventName", "Downloader"), ("Redirects", redirects),
				("ContextAcquireMs", contextAcquire.TotalMilliseconds), ("NavigationMs", navigation.TotalMilliseconds),
				("SerializationMs", serialization.TotalMilliseconds), ("PageCloseMs", pageClose.TotalMilliseconds),
				("TotalMs", totalStopwatch.Elapsed.TotalMilliseconds), ("ContextWarm", lease.IsWarm), ("ServiceEventType", "ResponseReceived"),
				("CorrelationId", request.CorrelationId), ("AttemptId", request.AttemptId),
				("AttemptNumber", request.AttemptNumber), ("NormalizedHost", HostKey.Normalize(request.RequestUri)),
				("TrackingId", trackingId));
			return response;
		}

		private static bool IsUsableDocument(string html, int minimumCharacters) =>
			!string.IsNullOrWhiteSpace(html) && html.Length >= Math.Max(1, minimumCharacters) &&
			html.Contains("<body", StringComparison.OrdinalIgnoreCase) &&
			!html.Contains("chrome-error://", StringComparison.OrdinalIgnoreCase);

		private static int RemainingAttemptMilliseconds(Request request)
		{
			if (request.AttemptDeadlineTimestamp == 0) return request.Timeout;
			return Math.Max(1, (int)Math.Ceiling((request.AttemptDeadlineTimestamp - Stopwatch.GetTimestamp()) * 1000d / Stopwatch.Frequency));
		}

		private static async Task<T> AwaitWithinDeadline<T>(Task<T> task, Request request, bool allowGrace = false)
		{
			int remaining = RemainingAttemptMilliseconds(request) + (allowGrace ? 250 : 0);
			if (await Task.WhenAny(task, Task.Delay(remaining)).ConfigureAwait(false) != task)
			{
				_ = ObserveLateTaskAsync(task);
				throw new TimeoutException("AttemptDeadlineExceeded");
			}
			return await task.ConfigureAwait(false);
		}

		private static async Task AwaitWithinDeadline(Task task, Request request, bool allowGrace = false)
		{
			int remaining = RemainingAttemptMilliseconds(request) + (allowGrace ? 250 : 0);
			if (await Task.WhenAny(task, Task.Delay(remaining)).ConfigureAwait(false) != task)
			{
				_ = ObserveLateTaskAsync(task);
				throw new TimeoutException("AttemptDeadlineExceeded");
			}
			await task.ConfigureAwait(false);
		}

		private static async Task<IPage> AwaitPageWithinDeadline(Task<IPage> task, Request request)
		{
			int remaining = RemainingAttemptMilliseconds(request);
			if (await Task.WhenAny(task, Task.Delay(remaining)).ConfigureAwait(false) != task)
			{
				_ = CloseLatePageAsync(task);
				throw new TimeoutException("AttemptDeadlineExceeded");
			}
			return await task.ConfigureAwait(false);
		}

		private static async Task CloseLatePageAsync(Task<IPage> task)
		{
			try { await (await task.ConfigureAwait(false)).CloseAsync().ConfigureAwait(false); } catch { }
		}

		private static async Task ObserveLateTaskAsync(Task task)
		{
			try { await task.ConfigureAwait(false); } catch { }
		}

		private static string CreateContentFingerprint(string html)
		{
			var normalized = System.Text.RegularExpressions.Regex.Replace(html, @"\b\d{5,}\b|[0-9a-f]{8}-[0-9a-f-]{27,}", "#", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
			return normalized.Length <= 4096 ? normalized : normalized.Substring(0, 4096);
		}

		private static string SafeCategory(string value) => string.IsNullOrWhiteSpace(value) ? "other" : value.Length <= 32 ? value : value.Substring(0, 32);

		private static object SafeRequestSample(IRequest request, TimeSpan age)
		{
			if (!Uri.TryCreate(request.Url, UriKind.Absolute, out var uri)) return new { ResourceType = SafeCategory(request.ResourceType), AgeMs = age.TotalMilliseconds };
			var segments = uri.AbsolutePath.Split(new[] { '/' }, StringSplitOptions.RemoveEmptyEntries).Take(6).ToArray();
			return new { Host = uri.Host, PathShape = "/" + string.Join("/", segments.Select(_ => "*")), Method = SafeCategory(request.Method), ResourceType = SafeCategory(request.ResourceType), AgeMs = age.TotalMilliseconds, IsNavigation = request.IsNavigationRequest };
		}

		private static async Task<IEnumerable<RedirectResponse>> GetRedirectsAsync(IResponse response)
		{
			var list = new List<RedirectResponse>();
			var parent = response.Request.RedirectedFrom;
			var responseStart = response.Request.Timing.ResponseStart;

			while (parent != null)
			{
				var parentResponse = await parent.ResponseAsync().ConfigureAwait(false);
				var redirectedTo = parent.RedirectedTo;
				if (parentResponse == null || redirectedTo == null)
				{
					break;
				}

				list.Add(new RedirectResponse
				{
					RequestUri = new Uri(parent.Url),
					TargetUri = new Uri(redirectedTo.Url),
					StatusCode = (HttpStatusCode)parentResponse.Status,
					TimeToHeaders = TimeSpan.FromMilliseconds(parent.Timing.ResponseStart >= 0 ? parent.Timing.ResponseStart : responseStart),
				});
				parent = parent.RedirectedFrom;
			}

			list.Reverse();
			for (var index = 0; index < list.Count; index++)
			{
				list[index].Order = index;
			}

			return list;
		}

		private static async Task<HttpResponseMessage> ConvertIResponseToHttpResponse(IResponse playwrightResponse, IPage page, bool renderShadowRoots)
		{
			var httpResponse = new HttpResponseMessage((HttpStatusCode)playwrightResponse.Status)
			{
				Content = new System.Net.Http.StringContent(renderShadowRoots ? await page.ContentDeepAsync().ConfigureAwait(false) : await page.ContentAsync().ConfigureAwait(false), Encoding.UTF8, MediaTypeNames.Text.Html),
				RequestMessage = new HttpRequestMessage(new HttpMethod(playwrightResponse.Request.Method), playwrightResponse.Request.Url)
			};

			foreach (var header in playwrightResponse.Headers)
			{
				httpResponse.Content.Headers.TryAddWithoutValidation(header.Key, header.Value);
				httpResponse.Headers.TryAddWithoutValidation(header.Key, header.Value);
			}

			return httpResponse;
		}

		public string Name => Downloaders.Playwright;

		public void Dispose() => _contexts.Dispose();
	}
}
