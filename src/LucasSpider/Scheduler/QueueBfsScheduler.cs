using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler.Component;

namespace LucasSpider.Scheduler
{
	/// <summary>
	/// Memory-based breadth-first scheduling (without deduplicating URLs)
	/// </summary>
	public class QueueBfsScheduler : SchedulerBase
	{
		private readonly List<Request> _requests =
			new();

		/// <summary>
		/// Construction method
		/// </summary>
		public QueueBfsScheduler(IRequestHasher requestHasher) : base(new FakeDuplicateRemover(), requestHasher)
		{
		}

		protected override void DisposeItems() => _requests.Clear();

		protected override IEnumerable<Request> Items => _requests;

		/// <summary>
		/// If the request is not repeated, add it to the queue
		/// </summary>
		/// <param name="request">Request</param>
		protected override Task PushWhenNoDuplicate(Request request)
		{
			if (request == null)
			{
				return Task.CompletedTask;
			}

			_requests.Add(request);
			return Task.CompletedTask;
		}

		/// <summary>
		/// Remove the specified number of requests for the specified crawler from the queue
		/// </summary>
		/// <param name="count">Number of outputs</param>
		/// <returns>Request</returns>
		protected override Task<IEnumerable<Request>> ImplDequeueAsync(int count = 1)
		{
			var requests = _requests.Take(count).ToArray();

			if (requests.Length > 0)
			{
				_requests.RemoveRange(0, requests.Length);
			}

			return Task.FromResult(requests.Select(x => (Request)x.Clone()));
		}
	}
}
