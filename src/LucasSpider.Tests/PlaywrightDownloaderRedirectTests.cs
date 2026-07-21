using System;
using System.Collections.Generic;
using System.Net;
using System.Diagnostics;
using System.Threading.Tasks;
using LucasSpider.Downloader;
using LucasSpider.Http;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Playwright;
using Moq;
using Xunit;

namespace LucasSpider.Tests;

public sealed class PlaywrightDownloaderRedirectTests
{
    [Theory]
    [InlineData(PostLoadReadinessMode.LoadOnly)]
    [InlineData(PostLoadReadinessMode.Strict)]
    public async Task ReadinessModes_RejectUnusableDocument(PostLoadReadinessMode mode)
    {
        var browser = new Mock<IBrowser>();
        var context = new Mock<IBrowserContext>();
        var page = new Mock<IPage>();
        var navigationRequest = new Mock<IRequest>();
        var navigationResponse = new Mock<IResponse>();
        browser.Setup(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
        context.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
        context.Setup(value => value.NewPageAsync()).ReturnsAsync(page.Object);
        page.Setup(value => value.GotoAsync(It.IsAny<string>(), It.IsAny<PageGotoOptions>())).ReturnsAsync(navigationResponse.Object);
        page.Setup(value => value.WaitForLoadStateAsync(It.IsAny<LoadState>(), It.IsAny<PageWaitForLoadStateOptions>())).Returns(Task.CompletedTask);
        page.Setup(value => value.ContentAsync()).ReturnsAsync("<html><body>x</body></html>");
        page.Setup(value => value.CloseAsync(It.IsAny<PageCloseOptions>())).Returns(Task.CompletedTask);
        navigationResponse.SetupGet(value => value.Status).Returns(200);
        navigationResponse.SetupGet(value => value.Url).Returns("https://target.test/final");
        navigationResponse.SetupGet(value => value.Headers).Returns(new Dictionary<string, string>());
        navigationResponse.SetupGet(value => value.Request).Returns(navigationRequest.Object);
        navigationRequest.SetupGet(value => value.Method).Returns("GET");
        navigationRequest.SetupGet(value => value.Url).Returns("https://target.test/final");
        navigationRequest.SetupGet(value => value.RedirectedFrom).Returns((IRequest)null);
        navigationRequest.SetupGet(value => value.Timing).Returns(new RequestTimingResult { ResponseStart = 1 });

        using var downloader = new PlaywrightDownloader(browser.Object,
            Options.Create(new DownloaderOptions { PostLoadReadinessMode = mode, MinimumUsableDocumentCharacters = 128 }),
            NullLogger<PlaywrightDownloader>.Instance);

        Response response = await downloader.DownloadAsync(new Request("https://origin.test/start") { Timeout = 15_000, Hash = "unusable" });

        Assert.True((int)response.StatusCode < 100);
    }

    [Fact]
    public async Task RedirectedNavigation_CleanupFailureDoesNotOverridePrimaryResponse()
    {
        var browser = new Mock<IBrowser>();
        var context = new Mock<IBrowserContext>();
        var page = new Mock<IPage>();
        var navigationRequest = new Mock<IRequest>();
        var navigationResponse = new Mock<IResponse>();
        var timing = new RequestTimingResult { ResponseStart = 1 };

        browser.Setup(value => value.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
        context.Setup(value => value.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
        context.Setup(value => value.NewPageAsync()).ReturnsAsync(page.Object);
        page.Setup(value => value.GotoAsync("https://origin.test/start", It.IsAny<PageGotoOptions>())).ReturnsAsync(navigationResponse.Object);
        page.Setup(value => value.WaitForLoadStateAsync(LoadState.Load, It.IsAny<PageWaitForLoadStateOptions>())).Returns(Task.CompletedTask);
        page.Setup(value => value.CloseAsync(It.IsAny<PageCloseOptions>())).ThrowsAsync(new PlaywrightException("close failed"));
        page.Setup(value => value.ContentAsync()).ReturnsAsync("<html><body>usable redirect target</body></html>");
        navigationResponse.SetupGet(value => value.Status).Returns(200);
        navigationResponse.SetupGet(value => value.Url).Returns("https://target.test/final");
        navigationResponse.SetupGet(value => value.Headers).Returns(new Dictionary<string, string>());
        navigationResponse.SetupGet(value => value.Request).Returns(navigationRequest.Object);
        navigationRequest.SetupGet(value => value.Method).Returns("GET");
        navigationRequest.SetupGet(value => value.Url).Returns("https://target.test/final");
        navigationRequest.SetupGet(value => value.RedirectedFrom).Returns((IRequest)null);
        navigationRequest.SetupGet(value => value.Timing).Returns(timing);

        using var downloader = new PlaywrightDownloader(browser.Object,
            Options.Create(new DownloaderOptions { PostLoadReadinessMode = PostLoadReadinessMode.LoadOnly }),
            NullLogger<PlaywrightDownloader>.Instance);
        var request = new Request("https://origin.test/start") { Timeout = 15_000, Hash = "stable" };

        Response response = await downloader.DownloadAsync(request);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(new Uri("https://target.test/final"), response.TargetUrl);
    }

    [Fact]
    public async Task ContentStall_TimesOutWithoutReplacingFailureProvenance_AndQuarantinesContext()
    {
        var browser = new Mock<IBrowser>(); var context = new Mock<IBrowserContext>(); var page = new Mock<IPage>();
        var response = new Mock<IResponse>(); var navigation = new Mock<IRequest>();
        var stalledContent = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        browser.Setup(x => x.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
        context.Setup(x => x.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
        context.Setup(x => x.NewPageAsync()).ReturnsAsync(page.Object);
        context.Setup(x => x.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(Task.CompletedTask);
        page.Setup(x => x.GotoAsync(It.IsAny<string>(), It.IsAny<PageGotoOptions>())).ReturnsAsync(response.Object);
        page.Setup(x => x.WaitForLoadStateAsync(It.IsAny<LoadState>(), It.IsAny<PageWaitForLoadStateOptions>())).Returns(Task.CompletedTask);
        page.Setup(x => x.ContentAsync()).Returns(stalledContent.Task);
        page.Setup(x => x.CloseAsync(It.IsAny<PageCloseOptions>())).Returns(Task.CompletedTask);
        response.SetupGet(x => x.Request).Returns(navigation.Object);
        navigation.SetupGet(x => x.Timing).Returns(new RequestTimingResult { ResponseStart = 1 });

        using var downloader = new PlaywrightDownloader(browser.Object, Options.Create(new DownloaderOptions { PostLoadReadinessMode = PostLoadReadinessMode.LoadOnly }), NullLogger<PlaywrightDownloader>.Instance);
        var request = new Request("https://origin.test/stalled") { Timeout = 2_000, AttemptDeadlineTimestamp = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20 };
        Response result = await downloader.DownloadAsync(request);

        Assert.Equal(RequestFailureKind.Timeout, result.FailureKind);
        page.Verify(x => x.CloseAsync(It.IsAny<PageCloseOptions>()), Times.Once);
        context.Verify(x => x.CloseAsync(It.IsAny<BrowserContextCloseOptions>()), Times.AtLeastOnce);
        stalledContent.TrySetResult("<html><body>late content</body></html>");
    }

    [Fact]
    public async Task PageCreationStall_TimesOutQuarantinesContextAndClosesLatePage()
    {
        var browser = new Mock<IBrowser>(); var context = new Mock<IBrowserContext>(); var page = new Mock<IPage>();
        var created = new TaskCompletionSource<IPage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        browser.Setup(x => x.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
        context.Setup(x => x.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
        context.Setup(x => x.NewPageAsync()).Returns(created.Task);
        context.Setup(x => x.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(Task.CompletedTask);
        page.Setup(x => x.CloseAsync(It.IsAny<PageCloseOptions>())).Returns(() => { closed.TrySetResult(true); return Task.CompletedTask; });
        using var downloader = new PlaywrightDownloader(browser.Object, Options.Create(new DownloaderOptions()), NullLogger<PlaywrightDownloader>.Instance);
        var request = new Request("https://origin.test/page-stall") { Timeout = 2_000, AttemptDeadlineTimestamp = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20 };
        Response result = await downloader.DownloadAsync(request);
        Assert.Equal(RequestFailureKind.Timeout, result.FailureKind);
        context.Verify(x => x.CloseAsync(It.IsAny<BrowserContextCloseOptions>()), Times.AtLeastOnce);
        created.TrySetResult(page.Object);
        await closed.Task.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task PageCloseStall_PreservesPrimaryResponseAndReturnsWithinDeadline()
    {
        var browser = new Mock<IBrowser>(); var context = new Mock<IBrowserContext>(); var page = new Mock<IPage>();
        var request = new Mock<IRequest>(); var response = new Mock<IResponse>();
        var stalledClose = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        browser.Setup(x => x.NewContextAsync(It.IsAny<BrowserNewContextOptions>())).ReturnsAsync(context.Object);
        context.Setup(x => x.RouteAsync(It.IsAny<string>(), It.IsAny<Func<IRoute, Task>>(), It.IsAny<BrowserContextRouteOptions>())).Returns(Task.CompletedTask);
        context.Setup(x => x.NewPageAsync()).ReturnsAsync(page.Object); context.Setup(x => x.CloseAsync(It.IsAny<BrowserContextCloseOptions>())).Returns(Task.CompletedTask);
        page.Setup(x => x.GotoAsync(It.IsAny<string>(), It.IsAny<PageGotoOptions>())).ReturnsAsync(response.Object); page.Setup(x => x.WaitForLoadStateAsync(It.IsAny<LoadState>(), It.IsAny<PageWaitForLoadStateOptions>())).Returns(Task.CompletedTask);
        page.Setup(x => x.ContentAsync()).ReturnsAsync("<html><body>usable</body></html>"); page.Setup(x => x.CloseAsync(It.IsAny<PageCloseOptions>())).Returns(stalledClose.Task);
        response.SetupGet(x => x.Status).Returns(200); response.SetupGet(x => x.Url).Returns("https://origin.test/final"); response.SetupGet(x => x.Headers).Returns(new Dictionary<string,string>()); response.SetupGet(x => x.Request).Returns(request.Object);
        request.SetupGet(x => x.Method).Returns("GET"); request.SetupGet(x => x.Url).Returns("https://origin.test/final"); request.SetupGet(x => x.RedirectedFrom).Returns((IRequest)null); request.SetupGet(x => x.Timing).Returns(new RequestTimingResult { ResponseStart = 1 });
        using var downloader = new PlaywrightDownloader(browser.Object, Options.Create(new DownloaderOptions { PostLoadReadinessMode = PostLoadReadinessMode.LoadOnly }), NullLogger<PlaywrightDownloader>.Instance);
        var crawl = new Request("https://origin.test/close-stall") { Timeout = 2_000, AttemptDeadlineTimestamp = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 20 };
        Response result = await downloader.DownloadAsync(crawl);
        Assert.Equal(HttpStatusCode.OK, result.StatusCode);
        stalledClose.TrySetResult(null);
    }
}
