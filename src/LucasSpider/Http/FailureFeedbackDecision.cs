namespace LucasSpider.Http
{
	/// <summary>
	/// Describes whether failure feedback permits the current request to be retried immediately.
	/// </summary>
	public enum FailureFeedbackDecision
	{
		/// <summary>The host circuit remains closed and retry may continue.</summary>
		ContinueRetry,

		/// <summary>The host is parked temporarily and immediate retry must be suppressed.</summary>
		Parked,

		/// <summary>The host is permanently retired and retry must be suppressed.</summary>
		Retired
	}
}
