using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Kariz.Sdk.Services.Queue;
using Kariz.Sdk.Transport;
using Xunit;

namespace Kariz.Sdk.Tests;

/// <summary>Runs only against a local KARIZ_TEST_URL with KARIZ_TEST_KEY set.</summary>
public sealed class LocalDisconnectFactAttribute : FactAttribute
{
    public LocalDisconnectFactAttribute()
    {
        var url = Environment.GetEnvironmentVariable("KARIZ_TEST_URL");
        var key = Environment.GetEnvironmentVariable("KARIZ_TEST_KEY");
        if (string.IsNullOrWhiteSpace(url))
        {
            Skip = "KARIZ_TEST_URL is not set; set it to a localhost endpoint and set KARIZ_TEST_KEY to run disconnect tests.";
        }
        else if (string.IsNullOrWhiteSpace(key))
        {
            Skip = "KARIZ_TEST_KEY is not set; set both KARIZ_TEST_URL (localhost) and KARIZ_TEST_KEY to run disconnect tests.";
        }
        else if (!IsLocal(url))
        {
            Skip = $"KARIZ_TEST_URL ({url}) is not localhost; disconnect tests need a local endpoint.";
        }
    }

    internal static bool IsLocal(string url)
    {
        try
        {
            var endpoint = RpcTransport.ParseTarget(url).Endpoint;
            var uri = new Uri(endpoint);
            return uri.Host is "localhost" or "127.0.0.1" or "::1";
        }
        catch (KarizError)
        {
            return false;
        }
    }
}

public sealed class DisconnectTests
{
    [LocalDisconnectFact(Timeout = 30_000)]
    public async Task KeepsTheAckWhenTheConnectionDrops()
    {
        var url = Environment.GetEnvironmentVariable("KARIZ_TEST_URL")!;
        var key = Environment.GetEnvironmentVariable("KARIZ_TEST_KEY")!;
        var target = new Uri(RpcTransport.ParseTarget(url).Endpoint);
        var host = target.Host;
        var port = target.Port;

        var sockets = new ConcurrentBag<Socket>();
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var proxyPort = ((IPEndPoint)listener.LocalEndpoint).Port;

        var proxyTask = Task.Run(async () =>
        {
            while (true)
            {
                TcpClient client;
                try { client = await listener.AcceptTcpClientAsync(); }
                catch { return; }
                var upstream = new TcpClient();
                try { await upstream.ConnectAsync(host, port); }
                catch { client.Close(); continue; }

                sockets.Add(client.Client);
                sockets.Add(upstream.Client);
                _ = PipeAsync(client, upstream, sockets);
            }
        });

        try
        {
            await using var kariz = new KarizClient(new KarizOptions(ApiKey: key, Url: $"localhost:{proxyPort}"));
            var queue = kariz.Queue($"dotnet-drop-{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}");
            await queue.CreateAsync();
            await queue.SendAsync(1);

            var seen = new ConcurrentBag<string>();
            queue.Consume(async message =>
            {
                seen.Add(message.Id);
                if (seen.Count == 1)
                {
                    while (sockets.TryTake(out var socket))
                    {
                        try { socket.Dispose(); } catch { /* already closed */ }
                    }
                }
            }, new ConsumeOptions(OnError: _ => { }));

            await Task.Delay(5000);
            await queue.SendAsync(2);
            await Task.Delay(3000);
            var info = await queue.InfoAsync();
            Assert.Equal(0UL, info.InFlight);
            Assert.Equal(0UL, info.Ready);
            Assert.Equal(2, seen.Distinct().Count());
        }
        finally
        {
            listener.Stop();
            while (sockets.TryTake(out var socket))
            {
                try { socket.Dispose(); } catch { /* already closed */ }
            }
            await proxyTask;
        }
    }

    private static async Task PipeAsync(TcpClient client, TcpClient upstream, ConcurrentBag<Socket> sockets)
    {
        using (client)
        using (upstream)
        {
            try
            {
                await Task.WhenAll(
                    client.GetStream().CopyToAsync(upstream.GetStream()),
                    upstream.GetStream().CopyToAsync(client.GetStream()));
            }
            catch
            {
                // A dropped connection is expected by this test.
            }
            finally
            {
                sockets.TryTake(out _);
            }
        }
    }
}
