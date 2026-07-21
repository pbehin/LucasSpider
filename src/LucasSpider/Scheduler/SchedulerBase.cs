using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler.Component;

namespace LucasSpider.Scheduler
{
	public abstract class SchedulerBase : IScheduler, IAdmissionScheduler, IContinuationScheduler, IEmptyScheduler
	{
		// List schedulers only need to serialize synchronous physical list access.
		// Keeping an async semaphore across duplicate checks made IsEmpty/Dispose
		// synchronously wait for an async continuation and can deadlock a captured
		// synchronization context.
		private readonly SemaphoreSlim _physicalOperationGate = new(1, 1);
		private readonly IRequestHasher _requestHasher;
		private int _disposed;
		private int _disposeCleanupScheduled;
		protected bool IsDisposed => Volatile.Read(ref _disposed) != 0;

		protected readonly IDuplicateRemover DuplicateRemover;

		protected SchedulerBase(IDuplicateRemover duplicateRemover, IRequestHasher requestHasher)
		{
			DuplicateRemover = duplicateRemover;
			_requestHasher = requestHasher;
		}

		/// <summary>
		/// Reset duplicate remover
		/// </summary>
		public virtual async Task ResetDuplicateCheckAsync()
		{
			await DuplicateRemover.ResetDuplicateCheckAsync();
		}

		/// <summary>
		/// Reset duplicate remover for the specified request
		/// </summary>
		/// <param name="request"></param>
		public virtual async Task ResetDuplicateCheckForRequestAsync(Request request)
		{
			await DuplicateRemover.ResetDuplicateCheckForRequestAsync(request);
		}

		public virtual Task SuccessAsync(Request request)
		{
			return Task.CompletedTask;
		}

		public virtual Task FailAsync(Request request)
		{
			return Task.CompletedTask;
		}

		// Lock order: duplicate admission completes before the short synchronous
		// physical-list section. PriorityQueueDistinctBfsScheduler overrides these
		// paths and owns its independent concurrent queue/lifecycle gate.
		public virtual bool IsEmpty()
		{
			if (!_physicalOperationGate.Wait(0)) return false;
			try { return !Items.Any(); }
			finally { _physicalOperationGate.Release(); }
		}
		protected abstract IEnumerable<Request> Items { get; }
		protected virtual void DisposeItems() { }

		/// <summary>
		/// If the request is not repeated, add it to the queue
		/// </summary>
		/// <param name="request">Request</param>
		protected abstract Task PushWhenNoDuplicate(Request request);

		/// <summary>
		/// Performs application-defined tasks associated with freeing, releasing, or resetting unmanaged resources.
		/// </summary>
		public virtual void Dispose()
		{
			if (Interlocked.Exchange(ref _disposed, 1) != 0)
			{
				return;
			}

			if (_physicalOperationGate.Wait(0))
			{
				try { DisposeItems(); }
				finally { _physicalOperationGate.Release(); }
			}
			else if (Interlocked.Exchange(ref _disposeCleanupScheduled, 1) == 0)
			{
				// Dispose cannot synchronously wait for an async custom operation: doing so can
				// deadlock a captured context. Queue exactly one cleanup behind that operation.
				_ = DisposeItemsAfterActiveOperationAsync();
			}
			DuplicateRemover.Dispose();
		}

		private async Task DisposeItemsAfterActiveOperationAsync()
		{
			await _physicalOperationGate.WaitAsync().ConfigureAwait(false);
			try { DisposeItems(); }
			finally { _physicalOperationGate.Release(); }
		}

		/// <summary>
		/// The total number of requests in the queue
		/// </summary>
		public virtual async Task<long> GetTotalAsync()
		{
			return await DuplicateRemover.GetTotalAsync();
		}

		/// <summary>
		/// Remove the specified number of requests for the specified crawler from the queue
		/// </summary>
		/// <param name="count">Number of outputs</param>
		/// <returns>Request</returns>
		protected abstract Task<IEnumerable<Request>> ImplDequeueAsync(int count = 1);

		public virtual async Task InitializeAsync(string spiderId)
		{
			await DuplicateRemover.InitializeAsync(spiderId);
		}

		public async Task<IEnumerable<Request>> DequeueAsync(int count = 1)
		{
			await _physicalOperationGate.WaitAsync().ConfigureAwait(false);
			try
			{
				if (Volatile.Read(ref _disposed) != 0) return Enumerable.Empty<Request>();
				return await ImplDequeueAsync(count).ConfigureAwait(false);
			}
			finally { _physicalOperationGate.Release(); }
		}

		/// <summary>
		/// Request to join the queue
		/// </summary>
		/// <param name="requests">Requests</param>
		/// <param name="checkDuplication">Whether to check for duplication</param>
		/// <returns>Number of queued entries</returns>
		public Task<int> EnqueueAsync(IEnumerable<Request> requests) => EnqueueAsyncCore(requests, true);
		public virtual async Task<IReadOnlyList<Request>> EnqueueWithResultAsync(IEnumerable<Request> requests, CancellationToken cancellationToken = default)
		{
			var accepted = new List<Request>();
			foreach (var request in requests)
			{
				if (cancellationToken.IsCancellationRequested)
				{
					if (accepted.Count > 0) return accepted;
					cancellationToken.ThrowIfCancellationRequested();
				}
				try
				{
					await _physicalOperationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
				}
				catch (OperationCanceledException) when (accepted.Count > 0)
				{
					return accepted;
				}
				try
				{
					// Admission state is mutated only after this cancellable gate is owned. Once it is
					// owned, finish the duplicate check/push as one transfer so cancellation cannot
					// leave a request remembered by the duplicate remover but absent from the queue.
					_requestHasher.ComputeHash(request);
					if (await DuplicateRemover.IsDuplicateAsync(request).ConfigureAwait(false)) continue;
					if (Volatile.Read(ref _disposed) != 0) continue;
					await PushWhenNoDuplicate(request).ConfigureAwait(false);
					accepted.Add(request);
				}
				finally { _physicalOperationGate.Release(); }
			}
			return accepted;
		}
		Task<int> IContinuationScheduler.EnqueueContinuationAsync(IEnumerable<Request> requests) => EnqueueAsyncCore(requests, false);

		protected virtual async Task<int> EnqueueAsyncCore(IEnumerable<Request> requests, bool checkDuplication)
		{
			var count = 0;
			foreach (var request in requests)
			{
				_requestHasher.ComputeHash(request);
				if (checkDuplication && await DuplicateRemover.IsDuplicateAsync(request).ConfigureAwait(false)) continue;
				await _physicalOperationGate.WaitAsync().ConfigureAwait(false);
				try
				{
					if (Volatile.Read(ref _disposed) != 0) continue;
					await PushWhenNoDuplicate(request).ConfigureAwait(false);
					count++;
				}
				finally { _physicalOperationGate.Release(); }
			}
			return count;
		}

		protected void ComputeHash(Request request) => _requestHasher.ComputeHash(request);
	}
}
