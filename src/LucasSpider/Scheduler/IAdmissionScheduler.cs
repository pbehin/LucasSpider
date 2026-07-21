using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using LucasSpider.Http;

namespace LucasSpider.Scheduler
{
	/// <summary>
	/// Optional exact-identity admission capability for schedulers. Implementations return only the
	/// original request instances that they admitted, in admission order; rejected instances are never
	/// returned. Cancellation before admission throws without transferring ownership. If cancellation is
	/// observed after one or more synchronous admissions, the accepted prefix is returned so ownership is
	/// never hidden from the caller.
	/// </summary>
	public interface IAdmissionScheduler
	{
		Task<IReadOnlyList<Request>> EnqueueWithResultAsync(IEnumerable<Request> requests, CancellationToken cancellationToken = default);
	}
}
