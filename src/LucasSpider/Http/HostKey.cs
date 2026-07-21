using System;
using System.Net;

namespace LucasSpider.Http
{
	/// <summary>
	/// Produces stable host keys for breaker attribution across crawler and downloader processes.
	/// </summary>
	public static class HostKey
	{
		/// <summary>
		/// Normalizes the host from <paramref name="uri"/> using its ASCII IDN form, without changing IP literals.
		/// </summary>
		/// <param name="uri">Absolute request URI.</param>
		/// <returns>Invariant lower-case host without a terminal dot, or an empty string when no host is available.</returns>
		public static string Normalize(Uri uri)
		{
			if (uri == null || !uri.IsAbsoluteUri)
			{
				return string.Empty;
			}

			var rawHost = uri.Host.TrimEnd('.');
			return IPAddress.TryParse(rawHost.Trim('[', ']'), out _) ? rawHost.ToLowerInvariant() : uri.IdnHost.TrimEnd('.').ToLowerInvariant();
		}

		/// <summary>
		/// Returns the host attributed to a response. The original request URI wins over the redirect target,
		/// so accounting, decisive checks, and circuit exclusion all use one host key.
		/// </summary>
		public static string GetAttributedHost(Response response)
		{
			return response == null ? string.Empty : Normalize(response.OriginalRequestUri ?? response.FailureContext?.RequestUri ?? response.TargetUrl);
		}
	}
}
