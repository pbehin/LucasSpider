using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using HWT;
using LucasSpider.Http;
using Microsoft.Extensions.Logging;

namespace LucasSpider.Infrastructure
{
	public class RequestedQueue : IDisposable
	{
		private const int ResponseTerminalOwner = 1;
		private const int QueueDeadlineTerminalOwner = 2;
		private const int MaximumTerminalRecords = 4096;
		private sealed class ActiveAttempt { public Request Request = null!; public Guid AttemptId; public int TerminalState; }
		private sealed class TerminalRecord { public string Hash = string.Empty; public int Owner; public long ExpiresAt; }
		private readonly TimeSpan _handoffGrace;
		private readonly ILogger<Spider> _logger;
		private readonly ConcurrentDictionary<Guid, ActiveAttempt> _dict = new();
		// Keep a bounded terminal record so a late downloader response can retain its AttemptId provenance.
		private readonly ConcurrentDictionary<Guid, TerminalRecord> _terminal = new();
		private readonly ConcurrentQueue<Guid> _terminalOrder = new();
		private readonly object _terminalLock = new();
		private readonly HashedWheelTimer _timer = new(TimeSpan.FromSeconds(1), 100000);
		private readonly ConcurrentQueue<Request> _queue = new();
		// Internal deterministic race seam; it is never set by application code.
		internal Action BeforeTimeoutDrainContinue { get; set; }
		public RequestedQueue(ILogger<Spider> logger = null, TimeSpan? handoffGrace = null)
		{
			_logger = logger;
			_handoffGrace = handoffGrace ?? TimeSpan.FromSeconds(2);
		}
		public int Count => _dict.Count;
		internal int TerminalRecordCount { get { lock (_terminalLock) { TrimTerminalRecords(); return _terminal.Count; } } }
		public IReadOnlyList<Uri> Uris => _dict.Values.Select(x => x.Request.RequestUri).ToList();

		public bool Enqueue(Request request)
		{
			if (request.Timeout < 2000) throw new SpiderException("Timeout should not less than 2000 milliseconds");
			if (request.AttemptId == Guid.Empty) request.AttemptId = Guid.NewGuid();
			var entry = new ActiveAttempt { Request = request, AttemptId = request.AttemptId };
			if (!_dict.TryAdd(entry.AttemptId, entry)) return false;
			long now = Stopwatch.GetTimestamp();
			long deadline = request.AttemptDeadlineTimestamp == 0 ? now + (long)(Stopwatch.Frequency * (request.Timeout / 1000d)) : request.AttemptDeadlineTimestamp;
			_timer.NewTimeout(new TimeoutTask(this, entry), TimeSpan.FromMilliseconds(Math.Max(1, (deadline - now) * 1000d / Stopwatch.Frequency)) + _handoffGrace);
			return true;
		}

		public Request Dequeue(Guid attemptId, string expectedHash)
		{
			lock (_terminalLock) TrimTerminalRecords();
			if (attemptId == Guid.Empty || string.IsNullOrWhiteSpace(expectedHash)) return null;
			if (!_dict.TryGetValue(attemptId, out var entry))
			{
				if (_terminal.TryGetValue(attemptId, out var terminal) && terminal.Hash == expectedHash)
				{
					LogLateCompletion(attemptId, "Response", terminal.Owner);
				}
				return null;
			}
			if (entry.Request.Hash != expectedHash) return null;
			return RemoveExact(entry) ? entry.Request : null;
		}

		public Request Dequeue(string hash)
		{
			var matches = _dict.Values.Where(x => x.Request.Hash == hash).Take(2).ToArray();
			return matches.Length == 1 && RemoveExact(matches[0]) ? matches[0].Request : null;
		}

		public Request[] GetAllTimeoutList()
		{
			var data = new List<Request>();
			while (_queue.TryDequeue(out var request))
			{
				data.Add(request);
				BeforeTimeoutDrainContinue?.Invoke();
			}
			return data.ToArray();
		}

		private bool RemoveExact(ActiveAttempt entry)
		{
			if (Interlocked.CompareExchange(ref entry.TerminalState, ResponseTerminalOwner, 0) != 0)
			{
				LogLateCompletion(entry, "Response", Volatile.Read(ref entry.TerminalState));
				return false;
			}

			RememberTerminal(entry);
			((ICollection<KeyValuePair<Guid, ActiveAttempt>>)_dict).Remove(new KeyValuePair<Guid, ActiveAttempt>(entry.AttemptId, entry));
			LogTerminal(entry, "Response");
			return true;
		}

		private void Timeout(ActiveAttempt entry)
		{
			if (Interlocked.CompareExchange(ref entry.TerminalState, QueueDeadlineTerminalOwner, 0) != 0)
			{
				LogLateCompletion(entry, "QueueDeadline", Volatile.Read(ref entry.TerminalState));
				return;
			}

			RememberTerminal(entry);
			((ICollection<KeyValuePair<Guid, ActiveAttempt>>)_dict).Remove(new KeyValuePair<Guid, ActiveAttempt>(entry.AttemptId, entry));
			_queue.Enqueue(entry.Request);
			LogTerminal(entry, "QueueDeadline");
		}

		private void LogTerminal(ActiveAttempt entry, string owner) => _logger?.LogInformation(
			"Attempt lifecycle terminal owner {TerminalOwner} for {AttemptId}", owner, entry.AttemptId);

		private void LogLateCompletion(ActiveAttempt entry, string contender, int owner) => _logger?.LogInformation(
			"Attempt lifecycle ignored late {Contender} completion for {AttemptId}; terminal owner {TerminalOwner}",
			contender, entry.AttemptId, owner == ResponseTerminalOwner ? "Response" : "QueueDeadline");
		private void LogLateCompletion(Guid attemptId, string contender, int owner) => _logger?.LogInformation(
			"Attempt lifecycle ignored late {Contender} completion for {AttemptId}; terminal owner {TerminalOwner}",
			contender, attemptId, owner == ResponseTerminalOwner ? "Response" : "QueueDeadline");

		private void RememberTerminal(ActiveAttempt entry)
		{
			lock (_terminalLock)
			{
				long expiresAt = Stopwatch.GetTimestamp() + (long)(Stopwatch.Frequency * Math.Max(1, _handoffGrace.TotalSeconds));
				_terminal[entry.AttemptId] = new TerminalRecord { Hash = entry.Request.Hash, Owner = Volatile.Read(ref entry.TerminalState), ExpiresAt = expiresAt };
				_terminalOrder.Enqueue(entry.AttemptId);
				TrimTerminalRecords();
			}
		}
		private void TrimTerminalRecords()
		{
			while (_terminalOrder.TryPeek(out Guid oldest) &&
				(_terminal.Count > MaximumTerminalRecords || (_terminal.TryGetValue(oldest, out TerminalRecord record) && record.ExpiresAt <= Stopwatch.GetTimestamp())))
			{
				_terminalOrder.TryDequeue(out Guid dequeued);
				if (dequeued == oldest) _terminal.TryRemove(dequeued, out _);
			}
		}
		private sealed class TimeoutTask : ITimerTask
		{
			private readonly RequestedQueue _queue; private readonly ActiveAttempt _entry;
			public TimeoutTask(RequestedQueue queue, ActiveAttempt entry) { _queue = queue; _entry = entry; }
			public Task RunAsync(ITimeout timeout) { _queue.Timeout(_entry); return Task.CompletedTask; }
			public void Cancel(ITimeout timeout) { }
		}
		public void Dispose() { _dict.Clear(); _terminal.Clear(); while (_terminalOrder.TryDequeue(out _)) { } while (_queue.TryDequeue(out _)) { } _timer.Stop(); _timer.Dispose(); }
	}
}
