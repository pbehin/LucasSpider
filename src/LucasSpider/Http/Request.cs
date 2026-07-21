using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Serialization;
using ConcurrentPriorityQueue.Core;
using LucasSpider.Extensions;
using LucasSpider.Infrastructure;
using MessagePack;

namespace LucasSpider.Http
{
	/// <summary>
	/// Request
	/// </summary>
	[Serializable]
	public class Request : IDisposable, ICloneable, IHavePriority<int>
	{
		private static HashSet<string> _hashBodyMethods = ["DELETE", "POST", "PATCH", "PUT"];

		[JsonInclude]
		private RequestHeaders _headers;
		[JsonInclude]
		private Version _version;
		[JsonInclude]
		private string _method;
		[JsonInclude]
		private Uri _requestUri;
		[JsonInclude]
		private object _content;

		[JsonInclude]
		private IDictionary<string, object> _properties;

		private bool _disposed;

		/// <summary>
		/// Request hash
		/// </summary>
		public string Hash { get; set; }

		/// <summary>
		/// Stable identifier for this logical request across retry attempts.
		/// </summary>
		public Guid CorrelationId { get; set; }

		/// <summary>
		/// Identifier unique to the current dispatch attempt.
		/// </summary>
		public Guid AttemptId { get; set; }

		/// <summary>Immutable process-local half-open probe generation carried by the concrete dispatch.</summary>
		public Guid? HostProbeToken { get; set; }

		/// <summary>
		/// One-based number of the current dispatch attempt.
		/// </summary>
		public int AttemptNumber { get; set; }

		/// <summary>
		/// UTC time at which the current dispatch attempt started.
		/// </summary>
		public DateTime AttemptStartedUtc { get; set; }

		/// <summary>Wire-safe terminal instant for the current attempt; translated to local monotonic time on receipt.</summary>
		public DateTimeOffset AttemptDeadlineUtc { get; set; }

		/// <summary>
		/// Process-local monotonic timestamp for the current attempt. This value is intentionally excluded
		/// from serialization because stopwatch timestamps cannot be compared across machines.
		/// </summary>
		[IgnoreMember, JsonIgnore, Newtonsoft.Json.JsonIgnore]
		public long AttemptStartedTimestamp { get; set; }

		[IgnoreMember, JsonIgnore, Newtonsoft.Json.JsonIgnore]
		public long AttemptDeadlineTimestamp { get; set; }

		/// <summary>
		/// Process-local version of the scheduler's logical entry. It is never part of
		/// a wire message or request identity.
		/// </summary>
		[IgnoreMember, JsonIgnore, Newtonsoft.Json.JsonIgnore]
		internal long SchedulerVersion { get; set; }

		/// <summary>
		/// Task ID
		/// </summary>
		public string Owner { get; set; }

		/// <summary>
		/// Request timeout in milliseconds
		/// </summary>
		/// <remarks>The timeout cannot be shorter than 2000 milliseconds<br/>Default is <b>30000</b></remarks>
		public int Timeout { get; set; } = 30000;

		/// <summary>
		/// Download agent ID
		/// </summary>
		public string Agent { get; set; }

		/// <summary>
		/// Download agent type
		/// </summary>
		public string Downloader { get; set; }

		/// <summary>
		/// Link depth
		/// </summary>
		public int Depth { get; set; }

		/// <summary>
		/// The speed of crawler at the time of request
		/// </summary>
		public double Speed { get; set; }

		/// <summary>
		/// Creation time
		/// </summary>
		public long Timestamp { get; set; }

		/// <summary>
		/// Download strategy
		/// </summary>
		public RequestPolicy Policy { get; set; }

		/// <summary>
		/// The number of times it has been retried. Exposed for read-only inspection by hosting
		/// applications (e.g. to detect the final attempt when retries are exhausted); the setter
		/// remains internal so callers still cannot mutate the retry count.
		/// </summary>
		public int RequestedTimes { get; internal set; }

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

		[Newtonsoft.Json.JsonIgnore]
		public object Content
		{
			get => _content;
			set =>
				_content = value switch
				{
					null => null,
					IHttpContent _ => value,
					_ => throw new ArgumentException("Content must be a IHttpContent")
				};
		}

		public string Method
		{
			get => _method;
			set => _method = value ?? throw new ArgumentNullException(nameof(value));
		}

		public Uri RequestUri
		{
			get => _requestUri;
			set =>
				/*if (value != null && value.IsAbsoluteUri && !UriUtilities.IsHttpUri(value))
				{
					throw new ArgumentException($"http base address required: {value}");
				}*/
				_requestUri = value;
		}

		public RequestHeaders Headers => _headers ??= new RequestHeaders();

		public IDictionary<string, object> Properties => _properties ??= new Dictionary<string, object>();

		[IgnoreMember, Newtonsoft.Json.JsonIgnore]
		// ReSharper disable once InconsistentNaming
		public string PPPoERegex
		{
			get => _properties.ContainsKey(Const.PPPoEPattern) ? _properties[Const.PPPoEPattern]?.ToString() : null;
			set => _properties[Const.PPPoEPattern] = value;
		}

		public Request()
			: this(null)
		{
		}

		public Request(string requestUri)
			: this(requestUri, null)
		{
		}

		public Request(string requestUri, Dictionary<string, object> properties = null)
			: this("Get", requestUri, properties)
		{
		}

		public Request(string method = "GET", string requestUri = null,
			Dictionary<string, object> properties = null) : this(method,
			string.IsNullOrEmpty(requestUri) ? null : new Uri(requestUri, UriKind.RelativeOrAbsolute), properties)
		{
		}

		public Request(string method = "GET", Uri requestUri = null, Dictionary<string, object> properties = null)
		{
			InitializeValues(method, requestUri);

			if (properties != null)
			{
				foreach (var property in properties)
				{
					Properties.Add(property.Key, property.Value);
				}
			}
		}

		public HttpRequestMessage ToHttpRequestMessage()
		{
			var httpRequestMessage =
				new HttpRequestMessage(
					string.IsNullOrWhiteSpace(Method)
						? HttpMethod.Get
						: new HttpMethod(Method.ToUpper()),
					RequestUri);

			foreach (var header in Headers)
			{
				httpRequestMessage.Headers.TryAddWithoutValidation(header.Key, header.Value);
			}

			if (Headers.UserAgent.IsNullOrEmpty())
			{
				httpRequestMessage.Headers.TryAddWithoutValidation(HeaderNames.UserAgent,
					"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36 Edg/149.0.0.0");
			}

			if(Headers.Accept.IsNullOrEmpty())
			{
				httpRequestMessage.Headers.TryAddWithoutValidation(HeaderNames.Accept,
					"text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7");
			}

			if (Content != null && _hashBodyMethods.Contains(Method.ToUpper()))
			{
				HttpContent httpContent;
				if (Content is StringContent stringContent)
				{
					var encoding = Encoding.GetEncoding(stringContent.EncodingName);
					httpContent = new System.Net.Http.StringContent(
						stringContent.Content, encoding, stringContent.MediaType);
				}
				else if (Content is ByteArrayContent byteArrayContent && byteArrayContent.Bytes != null)
				{
					httpContent = new System.Net.Http.ByteArrayContent(byteArrayContent.Bytes);
				}
				else
				{
					throw new NotSupportedException(
						$"Not supported http content: {Content.GetType().FullName}");
				}

				if (Content is IHttpContent requestContent)
				{
					foreach (var header in requestContent.Headers)
					{
						httpRequestMessage.Content.Headers.TryAddWithoutValidation(header.Key, header.Value);
					}
				}

				httpRequestMessage.Content = httpContent;
			}

			return httpRequestMessage;
		}

		public override string ToString()
		{
			var sb = new StringBuilder();
			sb.Append("Method: ");
			sb.Append(_method);
			sb.Append(", RequestUri: '");
			sb.Append(_requestUri == null ? "<null>" : _requestUri.ToString());
			sb.Append("', Version: ");
			sb.Append(_version);
			sb.Append(", Content: ");
			sb.Append(Content == null ? "<null>" : Content.GetType().ToString());
			sb.AppendLine(", Headers:");
			HeaderUtilities.DumpHeaders(sb, _headers, (Content as IHttpContent)?.Headers);
			return sb.ToString();
		}


		public object Clone()
		{
			var request = new Request
			{
				Owner = Owner,
				Agent = Agent,
				Downloader = Downloader,
				Depth = Depth,
				RequestUri = RequestUri,
				Method = Method,
				// Do you need to copy
				Timestamp = Timestamp,
				Content = (Content as IHttpContent)?.Clone(),
				Policy = Policy,
				RequestedTimes = RequestedTimes,
				Hash = Hash,
				CorrelationId = CorrelationId,
				AttemptId = AttemptId,
				HostProbeToken = HostProbeToken,
				AttemptNumber = AttemptNumber,
				AttemptStartedUtc = AttemptStartedUtc,
				AttemptDeadlineUtc = AttemptDeadlineUtc,
				AttemptStartedTimestamp = AttemptStartedTimestamp,
				AttemptDeadlineTimestamp = AttemptDeadlineTimestamp,
				SchedulerVersion = SchedulerVersion,
				Version = Version,
				Timeout = Timeout,
				Speed = Speed,
				Priority = Priority
			};
			foreach (var kv in Properties)
			{
				request.Properties.Add(kv.Key, kv.Value);
			}

			foreach (var kv in Headers)
			{
				request.Headers.Add(kv.Key, kv.Value);
			}

			return request;
		}

		protected virtual void Dispose(bool disposing)
		{
			if (!disposing || _disposed)
			{
				return;
			}

			_disposed = true;

			_headers?.Clear();
			_properties?.Clear();

			(Content as IDisposable)?.Dispose();
		}

		public void Dispose()
		{
			Dispose(true);
			GC.SuppressFinalize(this);
		}

		private void InitializeValues(
			string method, Uri requestUri)
		{
			if (string.IsNullOrWhiteSpace(method))
			{
				throw new ArgumentNullException(nameof(method));
			}

			if (requestUri != null && requestUri.IsAbsoluteUri && !UriUtilities.IsHttpUri(requestUri))
			{
				throw new ArgumentException("HTTP based URI is required", nameof(requestUri));
			}

			_properties = new Dictionary<string, object>();
			_method = method;
			_requestUri = requestUri;
			_version = HttpVersion.Version11;
		}

		public int Priority { get; set; }
	}
}
