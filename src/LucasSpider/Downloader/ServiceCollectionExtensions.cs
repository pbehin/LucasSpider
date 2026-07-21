using System;
using System.Linq;
using System.Net.Http;
using System.Threading;
using LucasSpider.Agent;
using LucasSpider.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Http;
using Microsoft.Extensions.Options;
using Microsoft.Playwright;

namespace LucasSpider.Downloader
{
	public static class ServiceCollectionExtensions
	{
		// Serialises a Playwright node-driver spawns across every crawler host in this process. Playwright's
		// CreateAsync() launches an external node.exe driver and completes a stdio handshake; that startup is
		// NOT safe to run concurrently. When several crawler hosts spin up their driver at overlapping times, the
		// freshly spawned process dies mid-handshake, surfacing as "TargetClosedException: Process exited" or
		// "IOException: The pipe is being closed". This gate makes the spawns strictly sequential while still
		// giving every crawler its own isolated driver + browser (see the IBrowser registration below).
		private static readonly SemaphoreSlim PlaywrightDriverGate = new(1, 1);

		/// <summary>
		/// Only local crawlers can configure a downloader. The downloader registration for distributed crawlers is in the downloader agent.
		/// </summary>
		/// <param name="builder">Host builder</param>
		/// <typeparam name="TDownloader">The downloader to use</typeparam>
		/// <returns>Host builder</returns>
		public static Builder UseDownloader<TDownloader>(this Builder builder)
			where TDownloader : class, IDownloader
		{
			return UseDownloader<TDownloader>(builder, options =>
			{
				options.MaximumAllowedRedirects = 5;
				options.TrackRedirects = true;
			});
		}

		/// <summary>
		/// Only local crawlers can configure a downloader. The downloader registration for distributed crawlers is in the downloader agent.
		/// </summary>
		/// <param name="builder">Host builder</param>
		/// <param name="configureOptions">Configure downloader options</param>
		/// <typeparam name="TDownloader">The downloader to use</typeparam>
		/// <returns>Host builder</returns>
		public static Builder UseDownloader<TDownloader>(this Builder builder, Action<DownloaderOptions> configureOptions)
			where TDownloader : class, IDownloader
		{
			builder.ConfigureServices(collection =>
			{
				collection.Configure(configureOptions);

				var genericType = typeof(TDownloader);
				var constructors = genericType.GetConstructors();
				if (constructors.Select(constructor => constructor.GetParameters()).Any(parameters => parameters.Any(p => typeof(IHttpClientFactory).IsAssignableFrom(p.ParameterType))))
				{
					collection.AddTransient<HttpMessageHandlerBuilder, DefaultHttpMessageHandlerBuilder>();
				}
				if (constructors.Select(constructor => constructor.GetParameters()).Any(parameters => parameters.Any(p => typeof(IBrowser).IsAssignableFrom(p.ParameterType))))
				{
					// Each crawler host owns its own isolated Playwright driver and browser process. Both are
					// registered as singletons on THIS host's container, so the container disposes them (killing the
					// node.exe driver and the browser) when the host is disposed - otherwise every crawler leaks a
					// driver + browser process for the lifetime of the app. The driver spawn is serialised through
					// PlaywrightDriverGate so concurrent crawler startups no longer kill each other's driver process.
					collection.AddSingleton(_ =>
					{
						PlaywrightDriverGate.Wait();
						try
						{
							return Playwright.CreateAsync().GetAwaiter().GetResult();
						}
						finally
						{
							PlaywrightDriverGate.Release();
						}
					});

					collection.AddSingleton(provider =>
					{
						var playwright = provider.GetRequiredService<IPlaywright>();
						return provider.GetService<IOptions<DownloaderOptions>>().Value.BrowserName switch
						{
							PlaywrightBrowserName.Chromium => playwright.Chromium.LaunchAsync().GetAwaiter().GetResult(),
							PlaywrightBrowserName.Firefox => playwright.Firefox.LaunchAsync().GetAwaiter().GetResult(),
							PlaywrightBrowserName.WebKit => playwright.Webkit.LaunchAsync().GetAwaiter().GetResult(),
							_ => throw new NotSupportedException("Not supported browser")
						};
					});
				}

				collection.AddAgent<TDownloader>(opts =>
				{
					opts.AgentId = ObjectId.CreateId().ToString();
					opts.AgentName = opts.AgentId;
				});
			});

			return builder;
		}
	}
}
