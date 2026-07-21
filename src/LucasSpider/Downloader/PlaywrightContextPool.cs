using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Threading.Tasks;
using Microsoft.Playwright;

namespace LucasSpider.Downloader
{
	internal sealed class PlaywrightContextPool : IDisposable
	{
		private readonly IBrowser _browser;
		private readonly DownloaderOptions _options;
		private readonly HashSet<string> _blockedResourceTypes;
		private readonly object _sync = new();
		private readonly Dictionary<ContextKey, Entry> _entries = new();
		private readonly HashSet<Entry> _quarantinedEntries = new();
		private bool _disposed;

		public PlaywrightContextPool(IBrowser browser, DownloaderOptions options)
		{
			_browser = browser ?? throw new ArgumentNullException(nameof(browser));
			_options = options ?? throw new ArgumentNullException(nameof(options));
			_blockedResourceTypes = new HashSet<string>(options.BlockedResourceTypes ?? Array.Empty<string>(), StringComparer.OrdinalIgnoreCase);
		}

		public async Task<ContextLease> RentAsync(Uri uri, string userAgent, int timeout, string owner = null, long deadlineTimestamp = 0)
		{
			if (uri == null)
			{
				throw new ArgumentNullException(nameof(uri));
			}

			var key = new ContextKey(uri.GetLeftPart(UriPartial.Authority), userAgent ?? string.Empty, owner ?? string.Empty);
			long deadline = deadlineTimestamp == 0 ? Stopwatch.GetTimestamp() + (long)(Math.Max(1, timeout) * Stopwatch.Frequency / 1000d) : deadlineTimestamp;
			Entry entry;
			bool isWarm;
			bool isNew = false;
			List<Entry> evicted;
			lock (_sync)
			{
				ThrowIfDisposed();
				if (!_entries.TryGetValue(key, out entry))
				{
					entry = new Entry(CreateContextAsync(key.UserAgent, deadline));
					_entries.Add(key, entry);
					isNew = true;
				}

				isWarm = entry.HasBeenLeased;
				entry.HasBeenLeased = true;
				entry.ActiveLeases++;
				entry.LastUsedUtc = DateTime.UtcNow;
				evicted = CollectEvictions(entry.LastUsedUtc, key);
			}

			await CloseEntriesAsync(evicted, deadline).ConfigureAwait(false);
			try
			{
				return new ContextLease(this, key, entry, await AwaitContextWithinDeadline(entry.ContextTask, deadline, isNew).ConfigureAwait(false), isWarm);
			}
			catch
			{
				RemoveFailedEntry(key, entry);
				await ReturnAsync(key, entry, deadline).ConfigureAwait(false);
				throw;
			}
		}

		public void Dispose()
		{
			List<Entry> entries;
			lock (_sync)
			{
				if (_disposed)
				{
					return;
				}

				_disposed = true;
				entries = _entries.Values.ToList();
				_entries.Clear();
			}

			CloseEntriesAsync(entries).GetAwaiter().GetResult();
		}

		private async Task<IBrowserContext> CreateContextAsync(string userAgent, long deadline)
		{
			var contextTask = _browser.NewContextAsync(new BrowserNewContextOptions { UserAgent = userAgent });
			var context = await AwaitContextWithinDeadline(contextTask, deadline, true).ConfigureAwait(false);
			context.SetDefaultNavigationTimeout(RemainingMilliseconds(deadline));
			context.SetDefaultTimeout(RemainingMilliseconds(deadline));
			try
			{
				await AwaitWithinBudget(context.RouteAsync("**/*", async route =>
				{
					if (_blockedResourceTypes.Contains(route.Request.ResourceType)) await route.AbortAsync().ConfigureAwait(false);
					else await route.ContinueAsync().ConfigureAwait(false);
				}), deadline).ConfigureAwait(false);
			}
			catch
			{
				try { await AwaitWithinBudget(context.CloseAsync(), deadline).ConfigureAwait(false); } catch { }
				throw;
			}
			return context;
		}

		private static int RemainingMilliseconds(long deadline) => Math.Max(1, (int)Math.Ceiling((deadline - Stopwatch.GetTimestamp()) * 1000d / Stopwatch.Frequency));

		private static async Task<IBrowserContext> AwaitContextWithinDeadline(Task<IBrowserContext> task, long deadline, bool disposeIfLate)
		{
			if (await Task.WhenAny(task, Task.Delay(RemainingMilliseconds(deadline))).ConfigureAwait(false) != task)
			{
				_ = ObserveLateContextAsync(task, disposeIfLate);
				throw new TimeoutException("AttemptDeadlineExceeded");
			}
			return await task.ConfigureAwait(false);
		}

		private static async Task AwaitWithinBudget(Task task, long deadline)
		{
			if (await Task.WhenAny(task, Task.Delay(RemainingMilliseconds(deadline))).ConfigureAwait(false) != task)
			{
				_ = ObserveLateTaskAsync(task);
				throw new TimeoutException("AttemptDeadlineExceeded");
			}
			await task.ConfigureAwait(false);
		}

		private static async Task ObserveLateContextAsync(Task<IBrowserContext> task, bool disposeIfLate)
		{
			try
			{
				IBrowserContext context = await task.ConfigureAwait(false);
				if (disposeIfLate) await context.CloseAsync().ConfigureAwait(false);
			}
			catch { }
		}

		private static async Task ObserveLateTaskAsync(Task task)
		{
			try { await task.ConfigureAwait(false); } catch { }
		}

		private async Task ReturnAsync(ContextKey key, Entry leaseEntry = null, long deadline = 0)
		{
			List<Entry> evicted;
			lock (_sync)
			{
				Entry entry = leaseEntry;
				if (entry is null && !_entries.TryGetValue(key, out entry)) return;

				entry.ActiveLeases = Math.Max(0, entry.ActiveLeases - 1);
				entry.LastUsedUtc = DateTime.UtcNow;
				bool isCurrentEntry = _entries.TryGetValue(key, out var currentEntry) && ReferenceEquals(currentEntry, entry);
				evicted = _disposed ? TakeAllEntries() : isCurrentEntry ? CollectEvictions(entry.LastUsedUtc, default) : [];
				if (_quarantinedEntries.Contains(entry) && entry.ActiveLeases == 0)
				{
					_quarantinedEntries.Remove(entry);
					evicted.Add(entry);
				}
			}
			await CloseEntriesAsync(evicted, deadline).ConfigureAwait(false);
		}

		private void Quarantine(ContextKey key, Entry leasedEntry, IBrowserContext context)
		{
			Entry? entry = null;
			bool closeNow = false;
			lock (_sync)
			{
				// Remove before closing so no later rent can reuse a context with a timed-out browser operation.
				entry = leasedEntry;
				if (_entries.TryGetValue(key, out var currentEntry) && ReferenceEquals(currentEntry, leasedEntry))
				{
					_entries.Remove(key);
				}
				_quarantinedEntries.Add(entry);
				closeNow = entry.ActiveLeases <= 1;
				if (closeNow) _quarantinedEntries.Remove(entry);
			}
			if (closeNow) _ = ObserveLateTaskAsync(context.CloseAsync());
		}

		private void RemoveFailedEntry(ContextKey key, Entry expectedEntry)
		{
			lock (_sync)
			{
				if (_entries.TryGetValue(key, out var currentEntry) && ReferenceEquals(currentEntry, expectedEntry))
				{
					_entries.Remove(key);
				}
			}
		}

		private List<Entry> CollectEvictions(DateTime now, ContextKey protectedKey)
		{
			var evicted = _entries
				.Where(pair => !pair.Key.Equals(protectedKey) && pair.Value.ActiveLeases == 0 && now - pair.Value.LastUsedUtc >= _options.OriginContextIdleTimeout)
				.ToList();

			foreach (var pair in evicted)
			{
				_entries.Remove(pair.Key);
			}

			while (_entries.Count > Math.Max(1, _options.MaximumOriginContexts))
			{
				var candidate = _entries
					.Where(pair => !pair.Key.Equals(protectedKey) && pair.Value.ActiveLeases == 0)
					.OrderBy(pair => pair.Value.LastUsedUtc)
					.FirstOrDefault();
				if (candidate.Equals(default(KeyValuePair<ContextKey, Entry>)))
				{
					break;
				}

				_entries.Remove(candidate.Key);
				evicted.Add(candidate);
			}

			return evicted.Select(pair => pair.Value).ToList();
		}

		private List<Entry> TakeAllEntries()
		{
			var entries = _entries.Values.ToList();
			_entries.Clear();
			return entries;
		}

		private static async Task CloseEntriesAsync(IEnumerable<Entry> entries, long deadline = 0)
		{
			foreach (var entry in entries)
			{
				try
				{
					IBrowserContext context = deadline == 0
						? await entry.ContextTask.ConfigureAwait(false)
						: await AwaitContextWithinDeadline(entry.ContextTask, deadline, true).ConfigureAwait(false);
					if (deadline == 0) await context.CloseAsync().ConfigureAwait(false);
					else await AwaitWithinBudget(context.CloseAsync(), deadline).ConfigureAwait(false);
				}
				catch
				{
					// ignored
				}
			}
		}

		private void ThrowIfDisposed()
		{
			if (_disposed)
			{
				throw new ObjectDisposedException(nameof(PlaywrightContextPool));
			}
		}

		internal sealed class ContextLease
		{
			private readonly PlaywrightContextPool _pool;
			private readonly ContextKey _key;
			private bool _returned;

			private readonly Entry _entry;
			internal ContextLease(PlaywrightContextPool pool, ContextKey key, Entry entry, IBrowserContext context, bool isWarm)
			{
				_pool = pool;
				_key = key;
				_entry = entry;
				Context = context;
				IsWarm = isWarm;
			}

			public IBrowserContext Context { get; }
			public bool IsWarm { get; }

			public async Task ReturnAsync(long deadlineTimestamp = 0)
			{
				if (_returned)
				{
					return;
				}

				_returned = true;
				await _pool.ReturnAsync(_key, _entry, deadlineTimestamp).ConfigureAwait(false);
			}

			public void MarkUnhealthy()
			{
				_pool.Quarantine(_key, _entry, Context);
			}
		}

		internal sealed class Entry
		{
			public Entry(Task<IBrowserContext> contextTask)
			{
				ContextTask = contextTask;
				LastUsedUtc = DateTime.UtcNow;
			}

			public Task<IBrowserContext> ContextTask { get; }
			public bool HasBeenLeased { get; set; }
			public int ActiveLeases { get; set; }
			public DateTime LastUsedUtc { get; set; }
		}

		internal readonly struct ContextKey : IEquatable<ContextKey>
		{
			public ContextKey(string origin, string userAgent, string owner = "") { Origin = origin; UserAgent = userAgent; Owner = owner ?? string.Empty; }
			public string Origin { get; }
			public string UserAgent { get; }
			public string Owner { get; }
			public bool Equals(ContextKey other) => string.Equals(Origin, other.Origin, StringComparison.OrdinalIgnoreCase) && string.Equals(UserAgent, other.UserAgent, StringComparison.Ordinal) && string.Equals(Owner, other.Owner, StringComparison.Ordinal);
			public override bool Equals(object obj) => obj is ContextKey other && Equals(other);
			public override int GetHashCode() => StringComparer.OrdinalIgnoreCase.GetHashCode(Origin) ^ StringComparer.Ordinal.GetHashCode(UserAgent) ^ StringComparer.Ordinal.GetHashCode(Owner);
		}
	}
}
