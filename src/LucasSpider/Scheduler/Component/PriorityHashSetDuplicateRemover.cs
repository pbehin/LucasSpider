using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using LucasSpider.Http;

namespace LucasSpider.Scheduler.Component
{
	internal enum PriorityRequestLifecycle { Pending, Claimed, Completed, Reset }

	internal sealed class PriorityRequestState
	{
		public PriorityRequestLifecycle Lifecycle;
		public int Priority;
		public long Version;
	}

	public class PriorityHashSetDuplicateRemover : IDuplicateRemover
	{
		private readonly object _sync = new();
		private readonly Dictionary<string, PriorityRequestState> _states = new();
		private string _spiderId;

		public Task InitializeAsync(string spiderId) { _spiderId = spiderId; return Task.CompletedTask; }
		public Task<bool> IsDuplicateAsync(Request request) { lock (_sync) { EnsureOwner(request); return Task.FromResult(_states.ContainsKey(request.Hash)); } }

		internal bool TryAdmit(Request request, Action<Request> enqueue)
		{
			lock (_sync)
			{
				EnsureOwner(request);
				if (!_states.TryGetValue(request.Hash, out var current))
				{
					var next = new PriorityRequestState { Lifecycle = PriorityRequestLifecycle.Pending, Priority = request.Priority, Version = 1 };
					request.SchedulerVersion = next.Version;
					enqueue(request);
					_states.Add(request.Hash, next);
					return true;
				}
				if (current.Lifecycle == PriorityRequestLifecycle.Reset)
				{
					var reopened = new PriorityRequestState { Lifecycle = PriorityRequestLifecycle.Pending, Priority = request.Priority, Version = current.Version + 1 };
					request.SchedulerVersion = reopened.Version;
					enqueue(request);
					_states[request.Hash] = reopened;
					return true;
				}
				if (current.Lifecycle != PriorityRequestLifecycle.Pending || request.Priority >= current.Priority) return false;
				var promoted = new PriorityRequestState { Lifecycle = PriorityRequestLifecycle.Pending, Priority = request.Priority, Version = current.Version + 1 };
				request.SchedulerVersion = promoted.Version;
				enqueue(request);
				_states[request.Hash] = promoted;
				return true;
			}
		}

		internal bool TryContinue(Request request, Action<Request> enqueue)
		{
			lock (_sync)
			{
				EnsureOwner(request);
				if (!_states.TryGetValue(request.Hash, out var current)
					|| current.Lifecycle is not (PriorityRequestLifecycle.Claimed or PriorityRequestLifecycle.Completed)
					|| current.Version != request.SchedulerVersion) return false;
				var next = new PriorityRequestState { Lifecycle = PriorityRequestLifecycle.Pending, Priority = request.Priority, Version = current.Version + 1 };
				request.SchedulerVersion = next.Version;
				enqueue(request);
				_states[request.Hash] = next;
				return true;
			}
		}

		internal bool TryClaim(Request request)
		{
			lock (_sync)
			{
				if (!_states.TryGetValue(request.Hash, out var current) || current.Lifecycle != PriorityRequestLifecycle.Pending || current.Version != request.SchedulerVersion || current.Priority != request.Priority) return false;
				current.Lifecycle = PriorityRequestLifecycle.Claimed;
				return true;
			}
		}

		internal void Complete(Request request)
		{
			lock (_sync)
				if (_states.TryGetValue(request.Hash, out var current) && current.Lifecycle == PriorityRequestLifecycle.Claimed && current.Version == request.SchedulerVersion) current.Lifecycle = PriorityRequestLifecycle.Completed;
		}

		internal long PendingCount { get { lock (_sync) return _states.Values.LongCount(x => x.Lifecycle == PriorityRequestLifecycle.Pending); } }
		public Task<long> GetTotalAsync() => Task.FromResult(PendingCount);
		public Task ResetDuplicateCheckAsync()
		{
			lock (_sync)
				foreach (var state in _states.Values) state.Lifecycle = PriorityRequestLifecycle.Reset;
			return Task.CompletedTask;
		}
		public Task ResetDuplicateCheckForRequestAsync(Request request)
		{
			lock (_sync)
			{
				EnsureOwner(request);
				if (_states.TryGetValue(request.Hash, out var current) && current.Version == request.SchedulerVersion)
				{
					current.Lifecycle = PriorityRequestLifecycle.Reset;
				}
			}
			return Task.CompletedTask;
		}
		public void Dispose() { lock (_sync) _states.Clear(); }

		private void EnsureOwner(Request request)
		{
			if (request == null) throw new ArgumentNullException(nameof(request));
			if (string.IsNullOrWhiteSpace(request.Owner) || request.Owner != _spiderId) throw new SpiderException("The identity of the crawler to which the request belongs is inconsistent with the identity of the crawler to which the duplicate remover belongs.");
		}
	}
}
