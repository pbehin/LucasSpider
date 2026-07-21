using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using LucasSpider.DataFlow;
using LucasSpider.DataFlow.Parser;
using LucasSpider.Downloader;
using LucasSpider.Http;
using LucasSpider.Infrastructure;
using LucasSpider.Scheduler;
using LucasSpider.Scheduler.Component;
using LucasSpider.Selector;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace LucasSpider.Tests;

public class CollectNewRequestTests
{
	public class TestSpider : Spider
	{
		public static readonly HashSet<string> CompletedUrls = new();
		public static Uri InitialUri { get; set; }

		public static IHost BuildHost()
		{
			var builder = Builder.CreateDefaultBuilder<TestSpider>(x =>
			{
				x.Speed = 500;
				x.EmptySleepTime = 0;
			});
			builder.UseDownloader<HttpClientDownloader>();
			builder.UseQueueDistinctBfsScheduler<HashSetDuplicateRemover>();
			return builder.Build();
		}

		class MyDataParser : DataParser
		{
			protected override Task ParseAsync(DataFlowContext context)
			{
				var request = context.Request;

				lock (CompletedUrls)
				{
					var url = request.RequestUri.ToString();
					CompletedUrls.Add(url);
					if (request.RequestUri.AbsolutePath == "/")
					{
						context.AddFollowRequests(new[] { new Uri(request.RequestUri, "/follow") });
					}
				}


				return Task.CompletedTask;
			}

			public override Task InitializeAsync()
			{
				return Task.CompletedTask;
			}
		}

		public TestSpider(IOptions<SpiderOptions> options, DependenceServices services,
			ILogger<Spider> logger) : base(
			options, services, logger)
		{
		}

		protected override async Task InitializeAsync(CancellationToken stoppingToken = default)
		{
			await AddRequestsAsync(new Request(InitialUri.ToString()));
			AddDataFlow(new MyDataParser());
		}
	}

	[Fact]
	public async Task CollectNewRequest()
	{
		TestSpider.CompletedUrls.Clear();
		await using var server = await LoopbackServer.StartAsync();
		TestSpider.InitialUri = server.RootUri;
		using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
		using var host = TestSpider.BuildHost();

		try
		{
			await host.RunAsync(timeout.Token);
		}
		finally
		{
			using var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
			await host.StopAsync(stopTimeout.Token);
		}

		Assert.Equal(2, TestSpider.CompletedUrls.Count);
		Assert.Contains(new Uri(server.RootUri, "/").AbsoluteUri, TestSpider.CompletedUrls);
		Assert.Contains(new Uri(server.RootUri, "/follow").AbsoluteUri, TestSpider.CompletedUrls);
	}

	private sealed class LoopbackServer : IAsyncDisposable
	{
		private readonly TcpListener _listener;
		private readonly CancellationTokenSource _stopping = new();
		private readonly Task _serveTask;

		private LoopbackServer(TcpListener listener)
		{
			_listener = listener;
			RootUri = new Uri($"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/");
			_serveTask = ServeAsync();
		}

		public Uri RootUri { get; }

		public static Task<LoopbackServer> StartAsync()
		{
			var listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			return Task.FromResult(new LoopbackServer(listener));
		}

		private async Task ServeAsync()
		{
			try
			{
				while (!_stopping.IsCancellationRequested)
				{
					using TcpClient client = await _listener.AcceptTcpClientAsync(_stopping.Token);
					await using NetworkStream stream = client.GetStream();
					using var reader = new StreamReader(stream, Encoding.ASCII, false, leaveOpen: true);
					while (!string.IsNullOrEmpty(await reader.ReadLineAsync(_stopping.Token)))
					{
					}

					byte[] response = Encoding.ASCII.GetBytes(
						"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK");
					await stream.WriteAsync(response, _stopping.Token);
				}
			}
			catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
			{
			}
		}

		public async ValueTask DisposeAsync()
		{
			_stopping.Cancel();
			_listener.Stop();
			try
			{
				await _serveTask;
			}
			catch (SocketException) when (_stopping.IsCancellationRequested)
			{
			}
			_stopping.Dispose();
		}
	}
}
