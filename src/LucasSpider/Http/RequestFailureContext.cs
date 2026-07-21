using System;
using System.Net;

namespace LucasSpider.Http
{
	/// <summary>
	/// Carries one classified request-attempt failure through retry and circuit-breaker feedback.
	/// </summary>
	public sealed class RequestFailureContext
	{
		/// <summary>Request URI for the failed attempt.</summary>
		public Uri RequestUri { get; set; }

		/// <summary>Normalized host used for breaker attribution.</summary>
		public string NormalizedHost { get; set; }

		/// <summary>Coarse transport status persisted by existing consumers.</summary>
		public HttpStatusCode StatusCode { get; set; }

		/// <summary>Typed failure classification.</summary>
		public RequestFailureKind FailureKind { get; set; }

		/// <summary>Bounded diagnostic reason supplied by the downloader.</summary>
		public string Reason { get; set; }

		/// <summary>One-based number of the failed attempt.</summary>
		public int AttemptNumber { get; set; }

		/// <summary>Whether the retry budget permits another attempt.</summary>
		public bool RetryEligible { get; set; }

		/// <summary>Measured duration of the failed attempt when available.</summary>
		public TimeSpan Elapsed { get; set; }

		/// <summary>Stable identifier for the logical request across retries.</summary>
		public Guid CorrelationId { get; set; }

		/// <summary>Identifier unique to this dispatch attempt.</summary>
		public Guid AttemptId { get; set; }

		/// <summary>Framework request hash for secondary correlation.</summary>
		public string RequestHash { get; set; }

		/// <summary>Component that produced the failure.</summary>
		public string Source { get; set; }

		/// <summary>Configured request timeout in milliseconds.</summary>
		public int ConfiguredTimeoutMs { get; set; }
	}
}
