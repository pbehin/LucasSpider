using System;

namespace LucasSpider
{
	public class SpiderOptions: ICloneable
	{
		/// <summary>Grace after an attempt deadline for downloader-to-queue handoff.</summary>
		public int QueueHandoffGraceMilliseconds { get; set; } = 2000;
		/// <summary>
		/// Request queue count limit
		/// </summary>
		public int RequestedQueueCount { get; set; } = 1000;

		/// <summary>
		/// Request link depth limit
		/// </summary>
		public int Depth { get; set; }

		/// <summary>
		/// Request retry limit
		/// </summary>
		public int RetriedTimes { get; set; } = 3;

		/// <summary>
		/// Timeout before exiting the crawler if no links in the queue
		/// </summary>
		public int EmptySleepTime { get; set; } = 60;

		/// <summary>
		/// Crawler collection speed, 1 means one request per second, 0.5 means 1 requests every other seconds, 5 means 5 requests per second
		/// </summary>
		public double Speed { get; set; } = 1;

		/// <summary>
		/// Requests queue batch size
		/// </summary>
		public uint Batch { get; set; } = 4;

		/// <summary>
		/// Whether to remove external links
		/// </summary>
		public bool RemoveOutboundLinks { get; set; } = false;

		/// <summary>
		/// Storage type: FullTypeName, AssemblyName
		/// </summary>
		public string StorageType { get; set; } = "LucasSpider.MySql.MySqlEntityStorage, LucasSpider.MySql";

		/// <summary>
		/// The time interval for getting new codes
		/// </summary>
		public int RefreshProxy { get; set; } = 30;

		/// <summary>
		/// The default request timeout in milliseconds
		/// </summary>
		/// <remarks>This can be overriden per request through overriding the <b>ConfigureRequest</b> method or directly providing preconfigured requests to the <b>AddRequestsAsync</b> method<br/>The timeout cannot be shorter than 2000 milliseconds<br/>Default is <b>30000</b></remarks>
		public int DefaultTimeout { get; set; } = 30000;

		/// <summary>
		/// The user agent to use for requests
		/// </summary>
		/// <remarks>This can be overriden per request through overriding the <b>ConfigureRequest</b> method or directly providing preconfigured requests to the <b>AddRequestsAsync</b> method<br/>Default is <b>null</b></remarks>
		public string UserAgent { get; set; } = null;

		/// <summary>
		/// Allow scheduling of duplicate requests if the previous request is already completed
		/// </summary>
		public bool AllowDuplicatedCompletedRequests { get; set; } = false;

		public object Clone()
		{
			return MemberwiseClone();
		}
	}
}
