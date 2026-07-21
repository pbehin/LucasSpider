using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading.Tasks;
using LucasSpider.Downloader;
using LucasSpider.Http;
using LucasSpider.Proxy;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace LucasSpider.Tests;

public sealed class HttpClientDownloaderCorrelationTests
{
    [Fact]
    public async Task TooManyRedirects_ResponseLogCarriesAttemptCorrelationAndOriginalHost()
    {
        // Arrange
        CapturingLogger logger = new();
        ScriptedRedirectDownloader downloader = new(logger, maximumAllowedRedirects: 1);
        Request request = new("https://origin.example/start")
        {
            Hash = "redirect-hash",
            CorrelationId = Guid.NewGuid(),
            AttemptId = Guid.NewGuid(),
            AttemptNumber = 2,
            Timeout = 15_000
        };

        // Act
        var response = await downloader.DownloadAsync(request);

        // Assert
        Assert.Equal((HttpStatusCode)ExtraHttpStatusCode.TooManyRedirects, response.StatusCode);
        var overflow = Assert.Single(logger.Records, record =>
            record.Message.Contains("too many redirects", StringComparison.OrdinalIgnoreCase));
        Assert.Equal("ResponseReceived", overflow.CapturedScope["ServiceEventType"]);
        Assert.Equal(request.CorrelationId, overflow.CapturedScope["CorrelationId"]);
        Assert.Equal(request.AttemptId, overflow.CapturedScope["AttemptId"]);
        Assert.Equal(request.AttemptNumber, overflow.CapturedScope["AttemptNumber"]);
        Assert.Equal("origin.example", overflow.CapturedScope["NormalizedHost"]);
        Assert.Equal(request.AttemptId, overflow.CapturedScope["TrackingId"]);
    }

    private sealed class ScriptedRedirectDownloader(
        ILogger<HttpClientDownloader> logger,
        int maximumAllowedRedirects)
        : HttpClientDownloader(
            new UnusedHttpClientFactory(),
            new EmptyProxyService(),
            logger,
            Options.Create(new DownloaderOptions { MaximumAllowedRedirects = maximumAllowedRedirects }))
    {
        protected override Task<HttpClient> CreateClientAsync(Request request) =>
            Task.FromResult(new HttpClient());

        protected override Task<HttpResponseMessage> SendAsync(
            HttpClient httpClient,
            HttpRequestMessage httpRequestMessage)
        {
            HttpResponseMessage response = new(HttpStatusCode.Found)
            {
                RequestMessage = httpRequestMessage
            };
            response.Headers.Location = new Uri("/next", UriKind.Relative);
            return Task.FromResult(response);
        }
    }

    private sealed class UnusedHttpClientFactory : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) =>
            throw new InvalidOperationException("The scripted downloader overrides client creation.");
    }

    private sealed class CapturingLogger : ILogger<HttpClientDownloader>
    {
        private IReadOnlyDictionary<string, object> _scope = new Dictionary<string, object>();

        public List<CapturedLog> Records { get; } = [];

        public IDisposable BeginScope<TState>(TState state) where TState : notnull
        {
            var previous = _scope;
            _scope = state as IReadOnlyDictionary<string, object>
                ?? new Dictionary<string, object>();
            return new Scope(() => _scope = previous);
        }

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception exception,
            Func<TState, Exception, string> formatter)
        {
            Records.Add(new CapturedLog(
                formatter(state, exception),
                new Dictionary<string, object>(_scope)));
        }
    }

    private sealed record CapturedLog(
        string Message,
        IReadOnlyDictionary<string, object> CapturedScope);

    private sealed class Scope(Action dispose) : IDisposable
    {
        public void Dispose() => dispose();
    }
}
