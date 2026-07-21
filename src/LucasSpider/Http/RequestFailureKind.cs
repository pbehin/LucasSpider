namespace LucasSpider.Http
{
	/// <summary>
	/// Identifies the transport or rendering failure observed for one request attempt.
	/// </summary>
	public enum RequestFailureKind
	{
		/// <summary>No failure was classified.</summary>
		None,

		/// <summary>The downloader exceeded its configured request timeout.</summary>
		Timeout,

		/// <summary>The dispatched request expired while waiting for a response message.</summary>
		QueueDeadline,

		/// <summary>DNS resolution failed.</summary>
		Dns,

		/// <summary>TLS negotiation failed.</summary>
		Tls,

		/// <summary>Remote certificate validation failed.</summary>
		Certificate,

		/// <summary>Browser navigation initiated a download instead of returning a document.</summary>
		BrowserDownloadStarting,

		/// <summary>Browser navigation produced no main-document response.</summary>
		BrowserNoResponse,

		/// <summary>A connection-level failure occurred.</summary>
		Connection,

		/// <summary>The failure could not be classified more specifically.</summary>
		Unknown
	}
}
