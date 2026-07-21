using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ConcurrentPriorityQueue;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler.Component;

namespace LucasSpider.Scheduler
{
	public class PriorityQueueDistinctBfsScheduler : SchedulerBase
	{
		private readonly ConcurrentPriorityByIntegerQueue<Request> _requests = new();
		private readonly PriorityHashSetDuplicateRemover _priorityDuplicateRemover;
		private readonly object _priorityOperationGate = new();

		public PriorityQueueDistinctBfsScheduler(IDuplicateRemover duplicateRemover, IRequestHasher requestHasher) : base(duplicateRemover, requestHasher)
		{
			_priorityDuplicateRemover = duplicateRemover as PriorityHashSetDuplicateRemover ?? throw new System.ArgumentException("PriorityHashSetDuplicateRemover is required.", nameof(duplicateRemover));
		}

		protected override IEnumerable<Request> Items => _requests;
		protected override Task PushWhenNoDuplicate(Request request) { _requests.Enqueue(request); return Task.CompletedTask; }
		protected override void DisposeItems()
		{
			lock (_priorityOperationGate)
			{
				while (_requests.Dequeue().IsSuccess) { }
			}
		}

		protected override Task<int> EnqueueAsyncCore(IEnumerable<Request> requests, bool checkDuplication)
		{
			var admitted = 0;
			lock (_priorityOperationGate)
			{
				if (IsDisposed) return Task.FromResult(0);
				foreach (var request in requests)
				{
					ComputeHash(request);
					var accepted = checkDuplication
						? _priorityDuplicateRemover.TryAdmit(request, item => _requests.Enqueue(item))
						: _priorityDuplicateRemover.TryContinue(request, item => _requests.Enqueue(item));
					if (accepted) admitted++;
				}
			}
			return Task.FromResult(admitted);
		}

		public override Task<IReadOnlyList<Request>> EnqueueWithResultAsync(
			IEnumerable<Request> requests,
			CancellationToken cancellationToken = default)
		{
			var accepted = new List<Request>();
			lock (_priorityOperationGate)
			{
				cancellationToken.ThrowIfCancellationRequested();
				if (IsDisposed) return Task.FromResult<IReadOnlyList<Request>>(accepted);
				foreach (Request request in requests)
				{
					if (cancellationToken.IsCancellationRequested)
					{
						return Task.FromResult<IReadOnlyList<Request>>(accepted);
					}

					ComputeHash(request);
					if (_priorityDuplicateRemover.TryAdmit(request, item => _requests.Enqueue(item)))
					{
						accepted.Add(request);
					}
				}
			}

			return Task.FromResult<IReadOnlyList<Request>>(accepted);
		}

		protected override Task<IEnumerable<Request>> ImplDequeueAsync(int count = 1)
		{
			var claimed = new List<Request>();
			lock (_priorityOperationGate)
			{
				if (IsDisposed) return Task.FromResult<IEnumerable<Request>>(claimed);
				while (claimed.Count < count)
				{
					var result = _requests.Dequeue();
					if (result.IsFailure) break;
					if (_priorityDuplicateRemover.TryClaim(result.Value)) claimed.Add((Request)result.Value.Clone());
				}
			}
			return Task.FromResult(claimed.AsEnumerable());
		}

		public override bool IsEmpty() => _priorityDuplicateRemover.PendingCount == 0;
		public override Task<long> GetTotalAsync() => Task.FromResult(_priorityDuplicateRemover.PendingCount);
		public override Task SuccessAsync(Request request) { _priorityDuplicateRemover.Complete(request); return Task.CompletedTask; }
		public override Task FailAsync(Request request) { _priorityDuplicateRemover.Complete(request); return Task.CompletedTask; }
	}
}
