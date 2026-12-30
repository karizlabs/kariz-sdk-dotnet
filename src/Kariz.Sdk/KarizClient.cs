using Kariz.Sdk.Services.Queue;
using Kariz.Sdk.Transport;
using QueueClient = Kariz.Sdk.Services.Queue.Queue;

namespace Kariz.Sdk;

/// <summary>Configuration for the KARIZ client.</summary>
/// <param name="ApiKey">Defaults to the KARIZ_API_KEY environment variable.</param>
/// <param name="Url">Defaults to KARIZ_URL, then KARIZ_QUEUE_URL, then kariz.net:443.</param>
public sealed record KarizOptions(string? ApiKey = null, string? Url = null);

/// <summary>Entry point for publishing, consuming and managing KARIZ queues.</summary>
public sealed class KarizClient : IAsyncDisposable
{
    private readonly QueueTransport transport;
    private readonly HashSet<IWorker> workers = new();
    private readonly object sync = new();
    private bool closed;

    public KarizClient(KarizOptions? options = null)
    {
        options ??= new KarizOptions();
        var apiKey = options.ApiKey ?? Environment.GetEnvironmentVariable("KARIZ_API_KEY");
        if (string.IsNullOrWhiteSpace(apiKey))
        {
            throw new KarizError(
                KarizErrorCode.Unauthenticated, "apiKey is missing: pass it or set KARIZ_API_KEY");
        }
        var url = options.Url
            ?? Environment.GetEnvironmentVariable("KARIZ_URL")
            ?? Environment.GetEnvironmentVariable("KARIZ_QUEUE_URL")
            ?? RpcTransport.DefaultUrl;
        transport = new QueueTransport(url, apiKey);
    }

    /// <summary>Gets a handle for a queue by name. The queue must exist before publishing or consuming.</summary>
    public QueueClient Queue(string name) => new(transport, name, worker =>
    {
        lock (sync)
        {
            if (closed) throw new KarizError(KarizErrorCode.Closed, "the client is closed");
            workers.Add(worker);
        }

        _ = worker.Closed.ContinueWith(_ =>
        {
            lock (sync) workers.Remove(worker);
        }, TaskScheduler.Default);
    });

    /// <summary>Lists all queues of the project. Needs queue:manage.</summary>
    public IAsyncEnumerable<QueueInfo> QueuesAsync(
        ListOptions? options = null, CancellationToken cancellationToken = default) =>
        Management.ListQueuesAsync(transport, options ?? new ListOptions(), cancellationToken);

    /// <summary>Stops all workers of this client, waits for their running handlers, then closes the connection.</summary>
    public async Task CloseAsync(int timeoutMs = 30_000)
    {
        IWorker[] snapshot;
        lock (sync)
        {
            closed = true;
            snapshot = workers.ToArray();
        }

        await Task.WhenAll(snapshot.Select(worker => worker.CloseAsync(timeoutMs))).ConfigureAwait(false);
        transport.Dispose();
    }

    public ValueTask DisposeAsync() => new(CloseAsync());
}
