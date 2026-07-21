using System;

namespace LucasSpider.Downloader
{
	public enum PostLoadReadinessMode { Strict, ContentStable, LoadOnly }

	public class DownloaderOptions
	{
		public PostLoadReadinessMode PostLoadReadinessMode { get; set; } = PostLoadReadinessMode.ContentStable;
		public int PostLoadReadinessTimeoutMilliseconds { get; set; } = 3000;
		public int ContentStabilityMilliseconds { get; set; } = 500;
		public int ContentFingerprintSampleMilliseconds { get; set; } = 250;
		public int MinimumUsableDocumentCharacters { get; set; } = 32;
		/// <summary>
		/// Resource types that do not contribute to extracted HTML and should be aborted during Playwright rendering.
		/// </summary>
		public string[] BlockedResourceTypes { get; set; } = ["image", "media", "font"];

		/// <summary>
		/// Maximum number of reusable Playwright contexts retained by one downloader.
		/// </summary>
		public int MaximumOriginContexts { get; set; } = 32;

		/// <summary>
		/// Duration an unused origin context may remain in the reusable context pool.
		/// </summary>
		public TimeSpan OriginContextIdleTimeout { get; set; } = TimeSpan.FromMinutes(10);

		/// <summary>
		/// Should the downloader track redirects.
		/// </summary>
		public bool TrackRedirects { get; set; } = true;

		/// <summary>
		/// Maximum number of allowed redirects.
		/// </summary>
		/// <remarks>Default is <b>5</b></remarks>
		public int MaximumAllowedRedirects { get; set; } = 5;

		/// <summary>
		/// The Playwright browser to use.
		/// </summary>
		/// <remarks>Default is <b>Chromium</b></remarks>
		public PlaywrightBrowserName BrowserName { get; set; } = PlaywrightBrowserName.Chromium;

		/// <summary>
		/// Should the Playwright downloader render shadow roots.
		/// </summary>
		/// <remarks>Default is <b>false</b></remarks>
		public bool RenderShadowRoots { get; set; }
	}
}
