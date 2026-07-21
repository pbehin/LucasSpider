using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using MessagePack;

namespace LucasSpider.Http
{
	[Serializable]
	public class Response : IDisposable, ICloneable
	{
		[JsonInclude]
		private Version _version;
		[JsonInclude]
		private ResponseHeaders _headers;
		[JsonInclude]
		private ResponseHeaders _trailingHeaders;
		private bool _disposed;

		public ResponseHeaders Headers => _headers ??= new ResponseHeaders();

		public ResponseHeaders TrailingHeaders => _trailingHeaders ??= new ResponseHeaders();

		public Encoding Encoding => IsSuccessStatusCode ? Content.GetEncoding() : null;

		public string Agent { get; set; }

		/// <summary>
		/// Request
		/// </summary>
		public string RequestHash { get; set; }

		/// <summary>Stable identifier for the logical request across retries.</summary>
		public Guid CorrelationId { get; set; }

		/// <summary>Identifier unique to the dispatch attempt that produced this response.</summary>
		public Guid AttemptId { get; set; }

		/// <summary>One-based number of the dispatch attempt that produced this response.</summary>
		public int AttemptNumber { get; set; }

		/// <summary>Typed failure classification; <see cref="RequestFailureKind.None"/> for normal responses.</summary>
		public RequestFailureKind FailureKind { get; set; }

		/// <summary>In-process failure feedback context; excluded from distributed response serialization.</summary>
		[IgnoreMember, JsonIgnore, Newtonsoft.Json.JsonIgnore]
		public RequestFailureContext FailureContext { get; set; }

		public Version Version
		{
			get => _version;
			set
			{
				if (value == null)
				{
					throw new ArgumentNullException(nameof(value));
				}

				_version = value;
			}
		}

		/// <summary>
		/// Response status code
		/// </summary>
		/// <remarks>The <b>StatusCode</b> will be <b>4</b> in case of a <b>Connection Timeout</b>, and <b>0</b> in case of <b>No Response</b></remarks>
		public HttpStatusCode StatusCode { get; set; }

		/// <summary>
		/// Response reason phrase
		/// </summary>
		public string ReasonPhrase { get; set; }

		/// <summary>
		/// Download content
		/// </summary>
		public ByteArrayContent Content { get; set; }

		/// <summary>
		/// Download time
		/// </summary>
		public TimeSpan Elapsed { get; set; }

		/// <summary>
		/// Final address
		/// </summary>
		public Uri TargetUrl { get; set; }

		/// <summary>Original request address before redirects.</summary>
		public Uri OriginalRequestUri { get; set; }

		/// <summary>
		/// Redirects before the final address
		/// </summary>
		public List<RedirectResponse> Redirects { get; set; }

		/// <summary>
		/// Time to download headers
		/// </summary>
		public TimeSpan TimeToHeaders { get; set; }

		public bool IsSuccessStatusCode =>
			StatusCode is >= HttpStatusCode.OK and <= (HttpStatusCode)299;

		public Response EnsureSuccessStatusCode()
		{
			if (!IsSuccessStatusCode)
			{
				throw new HttpRequestException("net_http_message_not_success_statuscode");
			}

			return this;
		}

		public string ReadAsString()
		{
			return Content.GetEncoding().GetString(Content.Bytes);
		}

		protected virtual void Dispose(bool disposing)
		{
			if (!disposing || _disposed)
			{
				return;
			}

			_disposed = true;

			_headers?.Clear();
			_headers = null;

			_trailingHeaders?.Clear();
			_trailingHeaders = null;

			Content?.Dispose();
		}

		public void Dispose()
		{
			Dispose(true);
			GC.SuppressFinalize(this);
		}

		public override string ToString()
		{
			var sb = new StringBuilder();
			sb.Append("StatusCode: ");
			sb.Append((int)StatusCode);
			sb.Append(", ReasonPhrase: '");
			sb.Append(ReasonPhrase ?? "<null>");
			sb.Append("', Version: ");
			sb.Append(_version);
			sb.Append(", Content: ");
			sb.Append(Content == null ? "<null>" : Content.GetType().ToString());
			sb.AppendLine(", Headers:");
			HeaderUtilities.DumpHeaders(sb, _headers, Content?.Headers);

			if (_trailingHeaders == null)
			{
				return sb.ToString();
			}

			sb.AppendLine(", Trailing Headers:");
			HeaderUtilities.DumpHeaders(sb, _trailingHeaders);

			return sb.ToString();
		}

		private static readonly Regex _redirectsRegex = new (@"(?:Load cannot follow more than \d+ redirections|net::ERR_TOO_MANY_REDIRECTS|NS_ERROR_REDIRECT_LOOP)");

		/// <summary>
		/// Classifies a downloader exception without collapsing connection failures into timeouts.
		/// </summary>
		/// <param name="exception">Downloader exception to classify.</param>
		/// <returns>The most specific supported request failure kind.</returns>
		public static RequestFailureKind ClassifyFailure(Exception exception)
		{
			if (exception == null)
			{
				return RequestFailureKind.Unknown;
			}

			for (Exception current = exception; current != null; current = current.InnerException)
			{
				if (current is TaskCanceledException or TimeoutException ||
					string.Equals(current.GetType().FullName, "Microsoft.Playwright.TimeoutException", StringComparison.Ordinal))
				{
					return RequestFailureKind.Timeout;
				}

				if (current is SocketException socketException &&
					socketException.SocketErrorCode is SocketError.HostNotFound or SocketError.NoData or SocketError.TryAgain)
				{
					return RequestFailureKind.Dns;
				}

				if (current is AuthenticationException)
				{
					return ContainsCertificateFailure(current.Message)
						? RequestFailureKind.Certificate
						: RequestFailureKind.Tls;
				}
			}

			string message = exception.ToString();
			if (message.IndexOf("Download is starting", StringComparison.OrdinalIgnoreCase) >= 0)
			{
				return RequestFailureKind.BrowserDownloadStarting;
			}

			if (ContainsCertificateFailure(message))
			{
				return RequestFailureKind.Certificate;
			}

			if (message.IndexOf("No such host", StringComparison.OrdinalIgnoreCase) >= 0 ||
				message.IndexOf("ERR_NAME_NOT_RESOLVED", StringComparison.OrdinalIgnoreCase) >= 0)
			{
				return RequestFailureKind.Dns;
			}

			if (message.IndexOf("TLS", StringComparison.OrdinalIgnoreCase) >= 0 ||
				message.IndexOf("SSL", StringComparison.OrdinalIgnoreCase) >= 0 ||
				message.IndexOf("handshake", StringComparison.OrdinalIgnoreCase) >= 0)
			{
				return RequestFailureKind.Tls;
			}

			return exception is HttpRequestException ? RequestFailureKind.Connection : RequestFailureKind.Unknown;
		}

		public static Response CreateFailedResponse(Exception exception, Request request)
		{
			if (exception == null) throw new ArgumentNullException(nameof(exception));
			if (request == null) throw new ArgumentNullException(nameof(request));

			var failureKind = ClassifyFailure(exception);
			var message = exception.Message;
			var isRedirects = _redirectsRegex.IsMatch(message);
			return CreateFailedResponse(failureKind == RequestFailureKind.Timeout
					? ResponseReasonPhraseConstants.ConnectionTimedOut
					: isRedirects
						? ResponseReasonPhraseConstants.TooManyRedirects
						: exception is HttpRequestException
							? ResponseReasonPhraseConstants.NoResponse
							: message,
				request,
				isRedirects ? RequestFailureKind.Unknown : failureKind);
		}

		public static Response CreateFailedResponse(string message, Request request)
		{
			return CreateFailedResponse(message, request, RequestFailureKind.Unknown);
		}

		/// <summary>Source-compatible factory retained for exception/hash-only callers.</summary>
		public static Response CreateFailedResponse(Exception exception, string requestHash)
		{
			if (exception == null) throw new ArgumentNullException(nameof(exception));
			var failureKind = ClassifyFailure(exception);
			var message = exception.Message;
			var isRedirects = _redirectsRegex.IsMatch(message);
			return CreateHashOnlyFailedResponse(
				failureKind == RequestFailureKind.Timeout
					? ResponseReasonPhraseConstants.ConnectionTimedOut
					: isRedirects
						? ResponseReasonPhraseConstants.TooManyRedirects
						: exception is HttpRequestException
							? ResponseReasonPhraseConstants.NoResponse
							: message,
				requestHash,
				isRedirects ? RequestFailureKind.Unknown : failureKind);
		}

		/// <summary>Source-compatible factory retained for callers that only carry a request hash.</summary>
		public static Response CreateFailedResponse(string message, string requestHash)
		{
			return CreateHashOnlyFailedResponse(message, requestHash, RequestFailureKind.Unknown);
		}

		/// <summary>Source-compatible typed factory retained for hash-only callers.</summary>
		public static Response CreateFailedResponse(string message, string requestHash, RequestFailureKind failureKind)
		{
			return CreateHashOnlyFailedResponse(message, requestHash, failureKind);
		}

		private static Response CreateHashOnlyFailedResponse(string message, string requestHash, RequestFailureKind failureKind)
		{
			var isTimeout = failureKind is RequestFailureKind.Timeout or RequestFailureKind.QueueDeadline ||
				message == ResponseReasonPhraseConstants.ConnectionTimedOut;
			var isRedirects = message == ResponseReasonPhraseConstants.TooManyRedirects;
			return new Response
			{
				RequestHash = requestHash,
				StatusCode = (HttpStatusCode)(isTimeout ? ExtraHttpStatusCode.Timeout : isRedirects ? ExtraHttpStatusCode.TooManyRedirects : ExtraHttpStatusCode.ConnectionError),
				ReasonPhrase = message,
				FailureKind = isTimeout && failureKind == RequestFailureKind.Unknown ? RequestFailureKind.Timeout : failureKind,
				Version = HttpVersion.Version11
			};
		}

		/// <summary>
		/// Creates a failed response with an explicit typed failure classification.
		/// </summary>
		/// <param name="message">Diagnostic reason phrase.</param>
		/// <param name="request">Request that failed.</param>
		/// <param name="failureKind">Typed failure classification.</param>
		/// <returns>A response carrying request correlation and failure details.</returns>
		public static Response CreateFailedResponse(string message, Request request, RequestFailureKind failureKind)
		{
			if (request == null) throw new ArgumentNullException(nameof(request));

			var isTimeout = failureKind is RequestFailureKind.Timeout or RequestFailureKind.QueueDeadline ||
				message == ResponseReasonPhraseConstants.ConnectionTimedOut;
			var isRedirects = message == ResponseReasonPhraseConstants.TooManyRedirects;

			var response = new Response
			{
				StatusCode = (HttpStatusCode)(isTimeout ? ExtraHttpStatusCode.Timeout : isRedirects ? ExtraHttpStatusCode.TooManyRedirects : ExtraHttpStatusCode.ConnectionError),
				ReasonPhrase = message,
				FailureKind = isTimeout && failureKind == RequestFailureKind.Unknown ? RequestFailureKind.Timeout : failureKind,
				Version = HttpVersion.Version11,
			};

			return response.AttachRequestContext(request);
		}

		/// <summary>
		/// Copies stable request and attempt correlation fields onto this response.
		/// </summary>
		/// <param name="request">Request that produced the response.</param>
		/// <returns>This response instance.</returns>
		public Response AttachRequestContext(Request request)
		{
			if (request == null) throw new ArgumentNullException(nameof(request));

			RequestHash = request.Hash;
			CorrelationId = request.CorrelationId;
			AttemptId = request.AttemptId;
			AttemptNumber = request.AttemptNumber;
			OriginalRequestUri = request.RequestUri;
			TargetUrl ??= request.RequestUri;

			return this;
		}

		private static bool ContainsCertificateFailure(string message) =>
			message?.IndexOf("certificate", StringComparison.OrdinalIgnoreCase) >= 0 ||
			message?.IndexOf("NotTimeValid", StringComparison.OrdinalIgnoreCase) >= 0;

		public object Clone()
		{
			var response = new Response
			{
				Agent = Agent,
				RequestHash = RequestHash,
				CorrelationId = CorrelationId,
				AttemptId = AttemptId,
				AttemptNumber = AttemptNumber,
				FailureKind = FailureKind,
				Version = Version,
				StatusCode = StatusCode,
				ReasonPhrase = ReasonPhrase,
				Content = (ByteArrayContent)((Content as IHttpContent)?.Clone()),
				Elapsed = Elapsed,
				TargetUrl = TargetUrl,
				OriginalRequestUri = OriginalRequestUri,
				Redirects = [],
				TimeToHeaders = TimeToHeaders
			};

			foreach (var kv in Headers)
			{
				response.Headers.Add(kv.Key, kv.Value);
			}

			foreach (var kv in TrailingHeaders)
			{
				response.TrailingHeaders.Add(kv.Key, kv.Value);
			}

			foreach (var redirect in Redirects)
			{
				response.Redirects.Add((RedirectResponse)redirect.Clone());
			}

			return response;
		}
	}
}
