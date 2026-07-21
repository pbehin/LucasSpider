using System;
using System.Diagnostics;
using System.Threading.Tasks;
using LucasSpider.Downloader;
using Microsoft.Playwright;
using Moq;
using Xunit;

namespace LucasSpider.Tests
{
	public class PlaywrightDownloaderOptionsTests
	{
		[Fact]
		public void Defaults_BlockNonEssentialResources_AndBoundReadiness()
		{
			var options = new DownloaderOptions();

			Assert.Equal(new[] { "image", "media", "font" }, options.BlockedResourceTypes);
			Assert.Equal(32, options.MaximumOriginContexts);
			Assert.Equal(TimeSpan.FromMinutes(10), options.OriginContextIdleTimeout);
			Assert.Equal(PostLoadReadinessMode.ContentStable, options.PostLoadReadinessMode);
			Assert.InRange(options.PostLoadReadinessTimeoutMilliseconds, 1, 15_000);
			Assert.InRange(options.ContentStabilityMilliseconds, 1, options.PostLoadReadinessTimeoutMilliseconds);
			Assert.InRange(options.ContentFingerprintSampleMilliseconds, 1, options.PostLoadReadinessTimeoutMilliseconds);
			Assert.True(options.MinimumUsableDocumentCharacters > 0);
		}

		[Fact]
		public void ContextKey_IsCaseInsensitiveForOrigin_AndCaseSensitiveForUserAgent()
		{
			var first = new PlaywrightContextPool.ContextKey("https://EXAMPLE.test", "agent-a");
			var sameOrigin = new PlaywrightContextPool.ContextKey("https://example.test", "agent-a");
			var differentAgent = new PlaywrightContextPool.ContextKey("https://example.test", "agent-b");

			Assert.Equal(first, sameOrigin);
			Assert.NotEqual(first, differentAgent);
		}

		[Fact]
		public void ContextKey_DifferentOwnersDoNotShareBrowserStorage()
		{
			var first = new PlaywrightContextPool.ContextKey("https://example.test", "agent-a", "owner-one");
			var second = new PlaywrightContextPool.ContextKey("https://example.test", "agent-a", "owner-two");

			Assert.NotEqual(first, second);
		}

		[Fact]
		public async Task ContextPool_ReusesContextForSameOriginAndUserAgent()
		{
			var browser = new Mock<IBrowser>();
			var context = new Mock<IBrowserContext>();
			browser.Setup(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
			context.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);

			using var pool = new PlaywrightContextPool(browser.Object, new DownloaderOptions());
			var first = await pool.RentAsync(new Uri("https://example.test/one"), "agent", 15000);
			await first.ReturnAsync();
			var second = await pool.RentAsync(new Uri("https://example.test/two"), "agent", 15000);
			await second.ReturnAsync();

			Assert.False(first.IsWarm);
			Assert.True(second.IsWarm);
			browser.Verify(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>()), Times.Once);
		}

		[Fact]
		public async Task ContextPool_DifferentOwnersReceiveDifferentContexts()
		{
			var browser = new Mock<IBrowser>();
			var firstContext = new Mock<IBrowserContext>();
			var secondContext = new Mock<IBrowserContext>();
			browser.SetupSequence(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>()))
				.ReturnsAsync(firstContext.Object).ReturnsAsync(secondContext.Object);
			firstContext.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
			secondContext.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);

			using var pool = new PlaywrightContextPool(browser.Object, new DownloaderOptions());
			var first = await pool.RentAsync(new Uri("https://example.test/a"), "agent", 15000, "owner-one");
			var second = await pool.RentAsync(new Uri("https://example.test/b"), "agent", 15000, "owner-two");
			await first.ReturnAsync(); await second.ReturnAsync();

			Assert.NotSame(first.Context, second.Context);
			browser.Verify(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>()), Times.Exactly(2));
		}

		[Fact]
		public async Task ContextPool_DeadlineTimeout_ClosesLateCreatedContext()
		{
			var browser = new Mock<IBrowser>();
			var context = new Mock<IBrowserContext>();
			var created = new TaskCompletionSource<IBrowserContext>(TaskCreationOptions.RunContinuationsAsynchronously);
			var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
			browser.Setup(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).Returns(created.Task);
			context.Setup(value => value.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(() => { closed.TrySetResult(true); return Task.CompletedTask; });

			using var pool = new PlaywrightContextPool(browser.Object, new DownloaderOptions());
			long deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 100;
			await Assert.ThrowsAsync<TimeoutException>(() => pool.RentAsync(new Uri("https://example.test/late"), "agent", 15_000, deadlineTimestamp: deadline));
			created.SetResult(context.Object);
			await closed.Task.WaitAsync(TimeSpan.FromSeconds(1));
		}

		[Fact]
		public async Task ContextLease_ReturnAsync_DrainsOnlyQuarantinedEntryWithinDeadline_AndIsIdempotent()
		{
			var browser = new Mock<IBrowser>();
			var unhealthyContext = new Mock<IBrowserContext>();
			var replacementContext = new Mock<IBrowserContext>();
			var stalledClose = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
			browser.SetupSequence(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>()))
				.ReturnsAsync(unhealthyContext.Object)
				.ReturnsAsync(replacementContext.Object);
			unhealthyContext.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
			replacementContext.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
			unhealthyContext.Setup(value => value.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(stalledClose.Task);
			replacementContext.Setup(value => value.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(Task.CompletedTask);

			using var pool = new PlaywrightContextPool(browser.Object, new DownloaderOptions());
			var first = await pool.RentAsync(new Uri("https://example.test/first"), "agent", 15_000);
			var second = await pool.RentAsync(new Uri("https://example.test/second"), "agent", 15_000);
			first.MarkUnhealthy();
			var replacement = await pool.RentAsync(new Uri("https://example.test/replacement"), "agent", 15_000);

			await first.ReturnAsync(Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20);
			await second.ReturnAsync(Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20);
			await second.ReturnAsync(Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20);

			unhealthyContext.Verify(value => value.CloseAsync(It.IsAny<BrowserContextCloseOptions>()), Times.Once);
			replacementContext.Verify(value => value.CloseAsync(It.IsAny<BrowserContextCloseOptions>()), Times.Never);
			await replacement.ReturnAsync();
			stalledClose.TrySetResult(null);
		}
	}
}
