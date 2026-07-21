using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Threading.Tasks;
using LucasSpider.Extensions;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Proxy;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LucasSpider.Downloader
{
	public class HttpClientDownloader : IDownloader
	{
		private readonly IProxyService _proxyService;
		private readonly int _allowedRedirects;
		protected IHttpClientFactory HttpClientFactory { get; }
		protected ILogger Logger { get; }
		protected bool UseProxy { get; }

		public HttpClientDownloader(IHttpClientFactory httpClientFactory,
			IProxyService proxyService,
			ILogger<HttpClientDownloader> logger,
			IOptions<DownloaderOptions> options)
		{
			HttpClientFactory = httpClientFactory;
			Logger = logger;
			_proxyService = proxyService;
			_allowedRedirects = options.Value.MaximumAllowedRedirects;
			UseProxy = !(_proxyService is EmptyProxyService);
		}

		public async Task<Response> DownloadAsync(Request request)
		{
			var httpResponseMessages = new List<HttpResponseMessage>();
			var httpRequestMessages = new List<HttpRequestMessage>();
			var trackingId = request.AttemptId != Guid.Empty ? request.AttemptId : Guid.NewGuid();
			var attemptStopwatch = Stopwatch.StartNew();
			try
			{
				var httpRequestMessage = request.ToHttpRequestMessage();
				httpRequestMessages.Add(httpRequestMessage);

				var httpClient = await CreateClientAsync(request);
				var redirects = 0;
				var stopwatch = new Stopwatch();
				long headersTime;
				HttpResponseMessage httpResponseMessage;
				var redirectResponses = new List<RedirectResponse>();
				Uri targetUrl;
				bool redirected;
				var firstInChain = true;
				var originalUrl = httpRequestMessage.RequestUri.AbsoluteUri;
				do
				{
					var url = httpRequestMessage.RequestUri.AbsoluteUri;
					Logger.LogWithProperties(l => l.LogDebug("{Downloader} for {SpiderId} requesting {RequestUri}",
							nameof(HttpClientDownloader), request.Owner, url),
						("Hash", request.Hash),
						("Url", url),
						("OriginalUrl", originalUrl),
						("FirstInChain", firstInChain),
						("ServiceEventName", "Downloader"),
						("ServiceEventType", "RequestSent"),
						("CorrelationId", request.CorrelationId),
						("AttemptId", request.AttemptId),
						("AttemptNumber", request.AttemptNumber),
						("NormalizedHost", HostKey.Normalize(request.RequestUri)),
						("TrackingId", trackingId));

					stopwatch.Restart();
					httpResponseMessage = await SendAsync(httpClient, httpRequestMessage);
					var time = stopwatch.ElapsedMilliseconds;
					Logger.LogWithProperties(l => l.LogDebug("{Downloader} for {SpiderId} received header response for {RequestUri} in {ElapsedMilliseconds}ms",
							nameof(HttpClientDownloader), request.Owner, url, time),
						("Hash", request.Hash),
						("Url", url),
						("OriginalUrl", originalUrl),
						("FirstInChain", firstInChain),
						("ServiceEventName", "Downloader"),
						("ServiceEventType", "ResponseReceived"),
						("CorrelationId", request.CorrelationId),
						("AttemptId", request.AttemptId),
						("AttemptNumber", request.AttemptNumber),
						("NormalizedHost", HostKey.Normalize(request.RequestUri)),
						("TrackingId", trackingId));
					headersTime = stopwatch.ElapsedMilliseconds;

					var statusCode = httpResponseMessage.StatusCode;
					var location = httpResponseMessage.Headers.Location;

					httpResponseMessages.Add(httpResponseMessage);
					redirects++;
					targetUrl = httpResponseMessage.RequestMessage.RequestUri;
					redirected = (statusCode is >= (HttpStatusCode)301 and <= (HttpStatusCode)308) &&
					             location != null;

					if (redirected && redirects <= _allowedRedirects)
					{
						httpRequestMessage = ((Request)request.Clone()).ToHttpRequestMessage();
						httpRequestMessage.RequestUri = location.ToAbsoluteLocation(request.RequestUri);
						httpRequestMessages.Add(httpRequestMessage);

						redirectResponses.Add(new RedirectResponse
						{
							StatusCode = statusCode,
							TimeToHeaders = TimeSpan.FromMilliseconds(headersTime),
							RequestUri = targetUrl,
							TargetUri = httpRequestMessage.RequestUri,
							Order = redirects - 1
						});
					}
					else if (redirected && redirects > _allowedRedirects)
					{
						Logger.LogWithProperties(l => l.LogWarning("{Downloader} for {SpiderId} got too many redirects for {RequestUri}",
								nameof(HttpClientDownloader), request.Owner, url),
								("Hash", request.Hash),
								("Url", url),
								("OriginalUrl", originalUrl),
								("RedirectCount", redirects),
								("ServiceEventName", "Downloader"),
								("ServiceEventType", "ResponseReceived"),
								("CorrelationId", request.CorrelationId),
								("AttemptId", request.AttemptId),
								("AttemptNumber", request.AttemptNumber),
								("NormalizedHost", HostKey.Normalize(request.RequestUri)),
								("TrackingId", trackingId));

						var failedResponse = Response.CreateFailedResponse(ResponseReasonPhraseConstants.TooManyRedirects, request);
						failedResponse.Elapsed = attemptStopwatch.Elapsed;
						return failedResponse;
					}

					firstInChain = false;

					Logger.LogWithProperties(l => l.LogDebug("{Downloader} for {SpiderId} received response for {RequestUri} with {StatusCode}",
							nameof(HttpClientDownloader), request.Owner, url, statusCode),
						("Hash", request.Hash),
						("Url", url),
						("OriginalUrl", originalUrl),
						("Redirected", redirected),
						("ServiceEventName", "Downloader"),
						("ServiceEventType", "ResponseReceived"),
						("CorrelationId", request.CorrelationId),
						("AttemptId", request.AttemptId),
						("AttemptNumber", request.AttemptNumber),
						("NormalizedHost", HostKey.Normalize(request.RequestUri)),
						("TrackingId", trackingId));

				} while (redirected);

				var response = await HandleAsync(request, httpResponseMessage);
				if (response != null)
				{
					response.Version = response.Version == null ? HttpVersion.Version11 : response.Version;
					response.Elapsed = response.Elapsed > TimeSpan.Zero ? response.Elapsed : attemptStopwatch.Elapsed;
					response.AttachRequestContext(request);
					return response;
				}

				response = await httpResponseMessage.ToResponseAsync();
				attemptStopwatch.Stop();

				response.Elapsed = attemptStopwatch.Elapsed;
				response.RequestHash = request.Hash;
				response.Version = httpResponseMessage.Version;
				response.Redirects = redirectResponses;
				response.TimeToHeaders = TimeSpan.FromMilliseconds(headersTime);
				response.TargetUrl = targetUrl;
				response.AttachRequestContext(request);

				return response;
			}
			catch (Exception e)
			{
				var failedResponse = Response.CreateFailedResponse(e, request);
				failedResponse.Elapsed = attemptStopwatch.Elapsed;
				Logger.LogWithProperties(l => l.LogWarning(e, "{Downloader} {RequestUri} failed via {SpiderId} with status code: {StatusCode}, reason phrase: {ReasonPhrase}, speed {Speed}",
						nameof(HttpClientDownloader), request.RequestUri, request.Owner, failedResponse.StatusCode, failedResponse.ReasonPhrase, request.Speed),
					("Hash", request.Hash),
					("Url", request.RequestUri?.AbsoluteUri),
					("OriginalUrl", request.RequestUri?.AbsoluteUri),
					("ServiceEventName", "Downloader"),
					("ServiceEventType", "FailedResponse"),
					("CorrelationId", request.CorrelationId),
					("AttemptId", request.AttemptId),
					("AttemptNumber", request.AttemptNumber),
					("NormalizedHost", HostKey.Normalize(request.RequestUri)),
					("FailureKind", failedResponse.FailureKind),
					("ConfiguredTimeoutMs", request.Timeout),
					("ElapsedMs", failedResponse.Elapsed.TotalMilliseconds),
					("TrackingId", trackingId));
				return failedResponse;
			}
			finally
			{
				ObjectUtilities.DisposeSafelyAndLog(Logger, httpRequestMessages);
				ObjectUtilities.DisposeSafelyAndLog(Logger, httpResponseMessages);
			}
		}

		protected virtual Task<HttpResponseMessage> SendAsync(HttpClient httpClient,
			HttpRequestMessage httpRequestMessage)
		{
			return httpClient.SendAsync(httpRequestMessage, HttpCompletionOption.ResponseHeadersRead);
		}

		protected virtual async Task<HttpClient> CreateClientAsync(Request request)
		{
			string name;
			if (UseProxy)
			{
				var proxy = await _proxyService.GetAsync(request.Timeout);
				if (proxy == null)
				{
					throw new SpiderException("Failed to get proxy");
				}

				name = $"{Const.ProxyPrefix}{proxy}";
			}
			else
			{
				name = request.RequestUri.Host;
			}

			var client = HttpClientFactory.CreateClient(name);
			client.Timeout = TimeSpan.FromMilliseconds(request.Timeout);
			if (!string.IsNullOrEmpty(request.Headers.UserAgent))
			{
				client.DefaultRequestHeaders.UserAgent.ParseAdd(request.Headers.UserAgent);
			}

			return client;
		}

		protected virtual Task<Response> HandleAsync(Request request, HttpResponseMessage responseMessage)
		{
			return Task.FromResult((Response)null);
		}

		public virtual string Name => UseProxy ? Downloaders.ProxyHttpClient : Downloaders.HttpClient;
	}
}
