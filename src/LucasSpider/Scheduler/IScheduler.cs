using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using LucasSpider.Http;

namespace LucasSpider.Scheduler
{
	/// <summary>
	/// Scheduler interface
	/// </summary>
	public interface IScheduler : IDisposable
	{
		/// <summary>
		/// Initialization
		/// </summary>
		/// <param name="spiderId"></param>
		Task InitializeAsync(string spiderId);

		/// <summary>
		/// Remove the specified number of requests for the specified crawler from the queue
		/// </summary>
		/// <param name="count">Number of outputs</param>
		/// <returns>Request</returns>
		Task<IEnumerable<Request>> DequeueAsync(int count = 1);

		/// <summary>
		/// Request to join the queue
		/// </summary>
		/// <param name="requests">Requests</param>
		/// <param name="checkDuplication">Whether to check for duplication</param>
		/// <returns>Number of queued entries</returns>
		Task<int> EnqueueAsync(IEnumerable<Request> requests);

		/// <summary>
		/// The total number of requests in the queue
		/// </summary>
		Task<long> GetTotalAsync();

		/// <summary>
		/// Reset
		/// </summary>
		/// <returns></returns>
		Task ResetDuplicateCheckAsync();

		/// <summary>
		/// Reset the duplicate check for the specified request
		/// </summary>
		/// <param name="request"></param>
		/// <returns></returns>
		Task ResetDuplicateCheckForRequestAsync(Request request);

		/// <summary>
		/// Tag request successful
		/// </summary>
		/// <param name="request"></param>
		/// <returns></returns>
		Task SuccessAsync(Request request);

		/// <summary>
		/// Tag request failed
		/// </summary>
		/// <param name="request"></param>
		/// <returns></returns>
		Task FailAsync(Request request);

	}

	/// <summary>Optional synchronous emptiness capability supplied by built-in schedulers.</summary>
	public interface IEmptyScheduler
	{
		bool IsEmpty();
	}

	/// <summary>Internal additive continuation capability for versioned schedulers.</summary>
	internal interface IContinuationScheduler
	{
		Task<int> EnqueueContinuationAsync(IEnumerable<Request> requests);
	}

	internal static class SchedulerContinuationExtensions
	{
		internal static Task<int> EnqueueContinuationAsync(this IScheduler scheduler, IEnumerable<Request> requests) =>
			scheduler is IContinuationScheduler continuation
				? continuation.EnqueueContinuationAsync(requests)
				: scheduler.EnqueueAsync(requests);
	}
}
