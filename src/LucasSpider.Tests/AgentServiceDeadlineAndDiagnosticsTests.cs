using System;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using LucasSpider.Agent;
using LucasSpider.Downloader;
using LucasSpider.Extensions;
using LucasSpider.Http;
using LucasSpider.MessageQueue;
using LucasSpider.Statistics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Playwright;
using Moq;
using Xunit;

namespace LucasSpider.Tests;

public sealed class AgentServiceDeadlineAndDiagnosticsTests
{
    private static readonly MethodInfo HandleMessage = typeof(AgentService).GetMethod(
        "HandleMessageAsync", BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException("AgentService.HandleMessageAsync was not found.");

    private static readonly MethodInfo SafeRequestSample = typeof(PlaywrightDownloader).GetMethod(
        "SafeRequestSample", BindingFlags.Static | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException("PlaywrightDownloader.SafeRequestSample was not found.");

    [Fact]
    public async Task WireDeadline_SurvivesJsonAndMessagePack_AndAgentTranslatesOnlyRemainingBudget()
    {
        var source = new Request("https://example.test/path")
        {
            Hash = "deadline-wire",
            Owner = "spider-a",
            Timeout = 15_000,
            AttemptId = Guid.NewGuid(),
            AttemptDeadlineUtc = DateTimeOffset.UtcNow.AddMilliseconds(250)
        };

        string json = JsonSerializer.Serialize(source);
        Request jsonRoundTrip = JsonSerializer.Deserialize<Request>(json)!;
        byte[] payload = source.Serialize();
        Request messagePackRoundTrip = await payload.DeserializeAsync<Request>();

        Assert.Equal(source.AttemptDeadlineUtc, jsonRoundTrip.AttemptDeadlineUtc);
        Assert.Equal(source.AttemptDeadlineUtc, messagePackRoundTrip.AttemptDeadlineUtc);

        var queue = new Mock<IMessageQueue>(MockBehavior.Loose);
        queue.SetupGet(x => x.IsDistributed).Returns(false);
        var downloader = new Mock<IDownloader>();
        downloader.SetupGet(x => x.Name).Returns(Downloaders.Playwright);
        Request received = null;
        downloader.Setup(x => x.DownloadAsync(It.IsAny<Request>())).Returns<Request>(request =>
        {
            received = request;
            return Task.FromResult<Response>(null!);
        });
        var service = new AgentService(queue.Object, Options.Create(new AgentOptions { AgentId = "agent-a" }),
            Mock.Of<IHostApplicationLifetime>(), downloader.Object, new HostBuilderContext(new System.Collections.Generic.Dictionary<object, object>()),
            NullLogger<AgentService>.Instance, Mock.Of<IStatisticsClient>());

        long before = Stopwatch.GetTimestamp();
        await (Task)HandleMessage.Invoke(service, [payload])!;
        long after = Stopwatch.GetTimestamp();

        Assert.NotNull(received);
        Assert.Equal(source.AttemptDeadlineUtc, received!.AttemptDeadlineUtc);
        Assert.InRange(received.AttemptDeadlineTimestamp, before, after + (long)(Stopwatch.Frequency * .30));
        Assert.True(received.AttemptDeadlineTimestamp < before + (long)(Stopwatch.Frequency * 1),
            "Agent handoff must preserve the remaining wire budget instead of renewing the 15-second timeout.");
    }

    [Theory]
    [InlineData("https://example.test/users/alice@example.test/550e8400-e29b-41d4-a716-446655440000/reset-token/ZXlKaGJHY2lPaUppSXpJMU5pSjkuZXlKemRXSTZJbUZzYVdObEluMA?email=alice@example.test&token=secret", "alice@example.test", "550e8400-e29b-41d4-a716-446655440000", "reset-token", "ZXlKaGJHY2lPaUppSXpJMU5pSjkuZXlKemRXSTZJbUZzYVdObEluMA", "secret")]
    public void PendingRequestSample_RedactsSensitivePathAndOmitsQueryHeadersAndBodies(
        string url, params string[] forbidden)
    {
        var request = new Mock<IRequest>();
        request.SetupGet(x => x.Url).Returns(url);
        request.SetupGet(x => x.Method).Returns("POST");
        request.SetupGet(x => x.ResourceType).Returns("fetch");
        request.SetupGet(x => x.IsNavigationRequest).Returns(false);

        object sample = SafeRequestSample.Invoke(null, [request.Object, TimeSpan.FromMilliseconds(12)])!;
        string rendered = JsonSerializer.Serialize(sample);

        Assert.Contains("example.test", rendered);
        Assert.Contains("PathShape", rendered);
        Assert.DoesNotContain("?", rendered);
        foreach (string value in forbidden) Assert.DoesNotContain(value, rendered, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("authorization", rendered, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("cookie", rendered, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("body", rendered, StringComparison.OrdinalIgnoreCase);
    }
}
