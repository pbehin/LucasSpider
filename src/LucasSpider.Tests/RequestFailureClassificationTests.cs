using System;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading.Tasks;
using LucasSpider.Extensions;
using LucasSpider.Http;
using Xunit;

namespace LucasSpider.Tests;

public sealed class RequestFailureClassificationTests
{
    [Fact]
    public void DnsFailure_IsConnectionErrorWithDnsKind()
    {
        // Arrange
        Request request = CreateRequest();
        Exception exception = new HttpRequestException(
            "No such host is known",
            new SocketException((int)SocketError.HostNotFound));

        // Act
        Response response = Response.CreateFailedResponse(exception, request);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.ConnectionError, RequestFailureKind.Dns);
    }

    [Fact]
    public void TlsAlert_IsConnectionErrorWithTlsKind()
    {
        // Arrange
        Request request = CreateRequest();
        Exception exception = new AuthenticationException("TLS handshake alert 112");

        // Act
        Response response = Response.CreateFailedResponse(exception, request);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.ConnectionError, RequestFailureKind.Tls);
    }

    [Fact]
    public void InvalidCertificate_IsConnectionErrorWithCertificateKind()
    {
        // Arrange
        Request request = CreateRequest();
        Exception exception = new AuthenticationException("certificate chain failed: NotTimeValid");

        // Act
        Response response = Response.CreateFailedResponse(exception, request);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.ConnectionError, RequestFailureKind.Certificate);
    }

    [Fact]
    public void BrowserDownloadStarting_IsConnectionErrorWithBrowserKind()
    {
        // Arrange
        Request request = CreateRequest();
        Exception exception = new InvalidOperationException("Download is starting");

        // Act
        Response response = Response.CreateFailedResponse(exception, request);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.ConnectionError, RequestFailureKind.BrowserDownloadStarting);
    }

    [Fact]
    public void BrowserNoResponse_IsConnectionErrorWithBrowserKind()
    {
        // Arrange
        Request request = CreateRequest();

        // Act
        Response response = Response.CreateFailedResponse(
            ResponseReasonPhraseConstants.NoResponse,
            request,
            RequestFailureKind.BrowserNoResponse);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.ConnectionError, RequestFailureKind.BrowserNoResponse);
    }

    [Theory]
    [MemberData(nameof(TimeoutExceptions))]
    public void TrueTimeout_IsTimeoutStatusWithTimeoutKind(Exception exception)
    {
        // Arrange
        Request request = CreateRequest();

        // Act
        Response response = Response.CreateFailedResponse(exception, request);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.Timeout, RequestFailureKind.Timeout);
    }

    [Fact]
    public void QueueDeadline_IsTimeoutStatusWithQueueDeadlineKind()
    {
        // Arrange
        Request request = CreateRequest();

        // Act
        Response response = Response.CreateFailedResponse(
            ResponseReasonPhraseConstants.ConnectionTimedOut,
            request,
            RequestFailureKind.QueueDeadline);

        // Assert
        AssertFailure(response, ExtraHttpStatusCode.Timeout, RequestFailureKind.QueueDeadline);
    }

    [Fact]
    public async Task MessageSerialization_RoundTripsNewCorrelationFields()
    {
        // Arrange
        Request expected = CreateRequest();

        // Act
        byte[] payload = expected.Serialize();
        Request actual = await payload.DeserializeAsync<Request>();

        // Assert
        Assert.NotNull(actual);
        Assert.Equal(expected.CorrelationId, actual.CorrelationId);
        Assert.Equal(expected.AttemptId, actual.AttemptId);
        Assert.Equal(expected.AttemptNumber, actual.AttemptNumber);
        Assert.Equal(expected.AttemptStartedUtc, actual.AttemptStartedUtc);
    }

    [Fact]
    public async Task MessageSerialization_DefaultCorrelationFieldsRemainCompatible()
    {
        // Arrange
        Request expected = new("https://example.test/default") { Hash = "default-hash" };

        // Act
        byte[] payload = expected.Serialize();
        Request actual = await payload.DeserializeAsync<Request>();

        // Assert
        Assert.NotNull(actual);
        Assert.Equal(Guid.Empty, actual.CorrelationId);
        Assert.Equal(Guid.Empty, actual.AttemptId);
        Assert.Equal(0, actual.AttemptNumber);
        Assert.Equal(default, actual.AttemptStartedUtc);
    }

    [Fact]
    public void SuccessfulResponse_AttachRequestContextCopiesCorrelationFields()
    {
        // Arrange
        Request request = CreateRequest();
        Response response = new()
        {
            StatusCode = HttpStatusCode.OK,
            TargetUrl = new Uri("https://redirect-target.example/resource"),
            Elapsed = TimeSpan.FromMilliseconds(100)
        };

        // Act
        response.AttachRequestContext(request);

        // Assert
        Assert.Equal(request.Hash, response.RequestHash);
        Assert.Equal(request.CorrelationId, response.CorrelationId);
        Assert.Equal(request.AttemptId, response.AttemptId);
        Assert.Equal(request.AttemptNumber, response.AttemptNumber);
        Assert.Equal(TimeSpan.FromMilliseconds(100), response.Elapsed);
    }

    [Fact]
    public void AttachRequestContext_DoesNotProduceNegativeElapsedUnderClockSkew()
    {
        // Arrange
        Request request = CreateRequest();
        request.AttemptStartedUtc = DateTime.UtcNow.AddMinutes(5);
        Response response = new() { StatusCode = HttpStatusCode.OK };

        // Act
        response.AttachRequestContext(request);

        // Assert
        Assert.True(response.Elapsed >= TimeSpan.Zero);
    }

    public static TheoryData<Exception> TimeoutExceptions => new()
    {
        new TaskCanceledException("request timed out"),
        new TimeoutException("request timed out")
    };

    private static Request CreateRequest() => new("https://Example.test./path")
    {
        Hash = "request-hash",
        CorrelationId = Guid.NewGuid(),
        AttemptId = Guid.NewGuid(),
        AttemptNumber = 2,
        AttemptStartedUtc = DateTime.UtcNow.AddMilliseconds(-25),
        Timeout = 15_000
    };

    private static void AssertFailure(
        Response response,
        ExtraHttpStatusCode expectedStatus,
        RequestFailureKind expectedKind)
    {
        Assert.Equal((HttpStatusCode)expectedStatus, response.StatusCode);
        Assert.Equal(expectedKind, response.FailureKind);
        Assert.NotEqual(Guid.Empty, response.CorrelationId);
        Assert.NotEqual(Guid.Empty, response.AttemptId);
        Assert.Equal(2, response.AttemptNumber);
        Assert.Equal("example.test", HostKey.Normalize(response.TargetUrl));
    }
}
