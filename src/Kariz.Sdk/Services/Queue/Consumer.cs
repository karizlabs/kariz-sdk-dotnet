using Grpc.Core;
using QueueProto = KarizQueue.V1;

namespace Kariz.Sdk.Services.Queue;

/// <summary>A delivered message and the operations that settle or renew it.</summary>
public sealed class Message<T>
{
    internal Message(
        string id,
        byte[] body,
        T? data,
        string contentType,
        IReadOnlyDictionary<string, string> headers,
        int attempt,
        string groupId,
        Func<CancellationToken, Task> ack,
        Func<NackOptions?, CancellationToken, Task> nack,
        Func<CancellationToken, Task> extendLease)
    {
        Id = id;
        Body = body;
        Data = data;
        ContentType = contentType;
        Headers = headers;
        Attempt = attempt;
        GroupId = groupId;
        this.ack = ack;
        this.nack = nack;
        this.extendLease = extendLease;
    }

    public string Id { get; }
    /// <summary>JSON is deserialized into T, text is a string, other content types are byte arrays.</summary>
    public T? Data { get; }
    public byte[] Body { get; }
    public string ContentType { get; }
    public IReadOnlyDictionary<string, string> Headers { get; }
    /// <summary>1 on the first delivery.</summary>
    public int Attempt { get; }
    public string GroupId { get; }

    private readonly Func<CancellationToken, Task> ack;
    private readonly Func<NackOptions?, CancellationToken, Task> nack;
    private readonly Func<CancellationToken, Task> extendLease;

    /// <summary>Acknowledges the message. Calling it again is a no-op; throws if already nacked.</summary>
    public Task AckAsync(CancellationToken cancellationToken = default) => ack(cancellationToken);

    /// <summary>Gives the message back: retried by default, or dead-lettered with retryable: false.</summary>
    public Task NackAsync(NackOptions? options = null, CancellationToken cancellationToken = default) =>
        nack(options, cancellationToken);

    /// <summary>Adds the queue's visibility timeout to the lease once.</summary>
    public Task ExtendLeaseAsync(CancellationToken cancellationToken = default) => extendLease(cancellationToken);
}

/// <summary>
/// With autoAck (the default): returning normally acknowledges the message, throwing retries it
/// (or throws <see cref="NonRetryableError"/> to give up). With autoAck off, settle it yourself.
/// </summary>
public interface IWorker : IAsyncDisposable
{
    /// <summary>Finishes running handlers (up to timeoutMs, default 30000), then disconnects.</summary>
    Task CloseAsync(int timeoutMs = 30_000);

    /// <summary>Completes when the worker has stopped.</summary>
    Task Closed { get; }

    ValueTask IAsyncDisposable.DisposeAsync() => new(CloseAsync());
}

/// <summary>Options for a consumer worker.</summary>
/// <param name="Prefetch">How many messages are handled concurrently, 1 to 100. Default 1.</param>
/// <param name="LeaseDurationSeconds">Expected queue lease duration in seconds, used to schedule renewals. Default 60.</param>
/// <param name="AutoAck">True (default): returning acknowledges and throwing gives the message back.</param>
/// <param name="AutoExtendLease">Renews the lease of a message until it is settled. Default false.</param>
/// <param name="OnError">Connection problems and settlement warnings. Defaults to Console.Error.</param>
public sealed record ConsumeOptions(
    int Prefetch = 1,
    int LeaseDurationSeconds = 60,
    bool AutoAck = true,
    bool AutoExtendLease = false,
    Action<Exception>? OnError = null);

internal sealed class ConsumerWorker<T> : IWorker
{
    internal const int RoutineSessionMs = 10_000;

    private readonly QueueTransport transport;
    private readonly string queue;
    private readonly Func<Message<T>, Task> handler;
    private readonly int prefetch;
    private readonly bool autoAck;
    private readonly bool autoExtendLease;
    private readonly int leaseMs;
    private readonly Action<Exception> onError;
    private readonly CancellationTokenSource abort = new();
    private readonly TaskCompletionSource<bool> closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly object sync = new();
    private readonly HashSet<LeaseKeeper> keepers = new();

    private AsyncDuplexStreamingCall<QueueProto.ConsumeRequest, QueueProto.ConsumeResponse>? stream;
    private Task? loop;
    private Task? closePromise;
    private TaskCompletionSource<bool>? idle;
    private int inflight;
    private bool closing;

    internal ConsumerWorker(
        QueueTransport transport,
        string queue,
        Func<Message<T>, Task> handler,
        ConsumeOptions options)
    {
        this.transport = transport;
        this.queue = queue;
        this.handler = handler;
        prefetch = options.Prefetch;
        if (prefetch is < 1 or > 100)
        {
            throw Management.Invalid("prefetch must be an integer from 1 to 100");
        }
        autoAck = options.AutoAck;
        autoExtendLease = options.AutoExtendLease;
        if (options.LeaseDurationSeconds < 1)
        {
            throw Management.Invalid("leaseDurationSeconds must be at least 1");
        }
        leaseMs = options.LeaseDurationSeconds * 1000;
        onError = options.OnError ?? (error => Console.Error.WriteLine($"[kariz] {error.Message}"));
    }

    public Task Closed => closed.Task;

    internal AsyncDuplexStreamingCall<QueueProto.ConsumeRequest, QueueProto.ConsumeResponse>? Stream
    {
        get { lock (sync) return stream; }
    }

    internal void Start() => loop = RunAsync().ContinueWith(task =>
    {
        if (closePromise is null) closed.TrySetResult(true);
        return task;
    }, TaskScheduler.Default).Unwrap();

    public Task CloseAsync(int timeoutMs = 30_000)
    {
        lock (sync)
        {
            closePromise ??= ShutdownAsync(timeoutMs);
        }
        return closePromise;
    }

    private async Task ShutdownAsync(int timeoutMs)
    {
        lock (sync) closing = true;
        if (Volatile.Read(ref inflight) > 0)
        {
            Task idleTask;
            lock (sync) idle ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            idleTask = idle.Task;
            await Task.WhenAny(idleTask, Task.Delay(timeoutMs)).ConfigureAwait(false);
        }

        lock (sync)
        {
            foreach (var keeper in keepers) keeper.Stop();
            keepers.Clear();
        }

        abort.Cancel();
        try
        {
            if (stream is not null) await stream.RequestStream.CompleteAsync().ConfigureAwait(false);
        }
        catch
        {
            // The stream may already be broken; disposal below ends it.
        }

        if (loop is not null) await Task.WhenAny(loop, Task.Delay(2000)).ConfigureAwait(false);
        lock (sync) stream?.Dispose();
        if (loop is not null) await loop.ConfigureAwait(false);
        closed.TrySetResult(true);
    }

    private void Report(Exception error)
    {
        if (IsClosing && error is KarizError { Code: KarizErrorCode.Unknown }) return;
        try
        {
            onError(error);
        }
        catch
        {
            // A failing error handler must not stop the worker.
        }
    }

    private bool IsClosing
    {
        get { lock (sync) return closing; }
    }

    /// <summary>A connection that worked for a while and then dropped is reopened without a report.</summary>
    internal static bool IsRoutineDisconnect(string code, long livedMs) =>
        livedMs >= RoutineSessionMs && code is "unavailable" or "unknown" or "timeout";

    private async Task RunAsync()
    {
        var delay = 500;
        while (!IsClosing)
        {
            var startedAt = Environment.TickCount64;
            var received = false;
            try
            {
                received = await SessionAsync().ConfigureAwait(false);
            }
            catch (Exception error)
            {
                if (IsClosing) break;
                var failure = GrpcErrors.FromGrpc(error);
                if (!IsRoutineDisconnect(failure.CodeName, Environment.TickCount64 - startedAt)) Report(failure);
                if (failure.Code == KarizErrorCode.InvalidArgument)
                {
                    lock (sync) closing = true;
                    break;
                }
            }

            if (IsClosing) break;
            if (received || Environment.TickCount64 - startedAt > RoutineSessionMs) delay = 500;
            await Util.SleepAsync(Util.Jitter(delay), abort.Token).ConfigureAwait(false);
            delay = Math.Min(delay * 2, 15_000);
        }
    }

    private async Task<bool> SessionAsync()
    {
        var call = transport.CreateConsumeStream();
        lock (sync) stream = call;
        var received = false;
        try
        {
            await call.RequestStream.WriteAsync(new QueueProto.ConsumeRequest
            {
                Subscribe = new QueueProto.Subscribe
                {
                    Queue = queue,
                    Prefetch = (uint)prefetch,
                },
            }).ConfigureAwait(false);

            while (await call.ResponseStream.MoveNext(abort.Token).ConfigureAwait(false))
            {
                received = true;
                OnEvent(call.ResponseStream.Current);
            }
            return received;
        }
        finally
        {
            lock (sync)
            {
                if (ReferenceEquals(stream, call)) stream = null;
            }
            call.Dispose();
        }
    }

    private void OnEvent(QueueProto.ConsumeResponse response)
    {
        switch (response.EventCase)
        {
            case QueueProto.ConsumeResponse.EventOneofCase.Delivery:
                OnDelivery(response.Delivery);
                break;
            case QueueProto.ConsumeResponse.EventOneofCase.AckResult:
            case QueueProto.ConsumeResponse.EventOneofCase.NackResult:
                var accepted = response.EventCase == QueueProto.ConsumeResponse.EventOneofCase.AckResult
                    ? response.AckResult.Accepted
                    : response.NackResult.Accepted;
                if (!accepted)
                {
                    Report(new KarizError(
                        KarizErrorCode.FailedPrecondition,
                        "the server did not accept the settlement: the message lease had expired"));
                }
                break;
        }
    }

    private void OnDelivery(QueueProto.Delivery delivery)
    {
        if (IsClosing)
        {
            _ = NackInBackgroundAsync(delivery, true, "worker_closing", "worker is shutting down");
            return;
        }

        Interlocked.Increment(ref inflight);
        _ = Task.Run(async () =>
        {
            try
            {
                await ProcessAsync(delivery).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Report(error);
            }
            finally
            {
                if (Interlocked.Decrement(ref inflight) == 0)
                {
                    TaskCompletionSource<bool>? localIdle;
                    lock (sync) localIdle = idle;
                    localIdle?.TrySetResult(true);
                }
            }
        });
    }

    private sealed class DeliveryState
    {
        public string Status = "open";
        public Task? Pending;
        public LeaseKeeper? Keeper;
        public bool HandlerRunning = true;
    }

    private async Task ProcessAsync(QueueProto.Delivery delivery)
    {
        var state = new DeliveryState();
        if (autoExtendLease)
        {
            var keeper = new LeaseKeeper(
                async ct => (await ExtendByMessageIdAsync(delivery.MessageId, ct)).Accepted,
                leaseMs,
                Report,
                () =>
                {
                    if (state.HandlerRunning)
                    {
                        Report(new KarizError(
                            KarizErrorCode.FailedPrecondition,
                            "lease was lost; the message may be processed again"));
                    }
                    StopKeeper(state);
                });
            lock (state) state.Keeper = keeper;
            lock (sync) keepers.Add(keeper);
        }

        Exception? failure = null;
        var succeeded = false;
        try
        {
            await handler(ToMessage(delivery, state)).ConfigureAwait(false);
            succeeded = true;
        }
        catch (Exception error)
        {
            failure = error;
        }
        lock (state) state.HandlerRunning = false;

        Task? pending;
        lock (state) pending = state.Pending;
        if (pending is not null)
        {
            try { await pending.ConfigureAwait(false); } catch { /* already reported */ }
        }

        if (!autoAck)
        {
            if (!succeeded)
            {
                StopKeeper(state);
                var failureText = failure?.Message ?? "";
                Report(new Exception(
                    $"handler for message {delivery.MessageId} failed and autoAck is off, so the message stays open: {failureText}",
                    failure));
            }
            return;
        }

        StopKeeper(state);
        string status;
        lock (state) status = state.Status;
        if (status != "open")
        {
            if (!succeeded && failure is not null) Report(failure);
            return;
        }
        if (succeeded)
        {
            await AckInBackgroundAsync(delivery).ConfigureAwait(false);
            return;
        }

        var retryable = failure is not NonRetryableError;
        var name = failure?.GetType().Name ?? "Error";
        var text = failure?.Message ?? "";
        await NackInBackgroundAsync(delivery, retryable, name.Truncate(200), text.Truncate(1000))
            .ConfigureAwait(false);
    }

    private void StopKeeper(DeliveryState state)
    {
        LeaseKeeper? keeper;
        lock (state)
        {
            keeper = state.Keeper;
            state.Keeper = null;
        }
        if (keeper is null) return;
        keeper.Stop();
        lock (sync) keepers.Remove(keeper);
    }

    private Task SettleAsync(DeliveryState state, string target, Func<Task> run)
    {
        lock (state)
        {
            if (state.Status == target) return state.Pending ?? Task.CompletedTask;
            if (state.Status != "open")
            {
                return Task.FromException(new KarizError(
                    KarizErrorCode.FailedPrecondition, $"the message was already {state.Status}"));
            }
            state.Status = target;
        }
        StopKeeper(state);
        var task = RunAndResetAsync(state, run);
        lock (state) state.Pending = task;
        return task;
    }

    private static async Task RunAndResetAsync(DeliveryState state, Func<Task> run)
    {
        try
        {
            await run().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            lock (state)
            {
                state.Status = "open";
                state.Pending = null;
            }
            throw GrpcErrors.FromGrpc(error);
        }
    }

    private Message<T> ToMessage(QueueProto.Delivery delivery, DeliveryState state)
    {
        var body = delivery.Payload.ToByteArray();
        T? data;
        try
        {
            data = Codec.Decode<T>(body, delivery.ContentType);
        }
        catch (Exception error)
        {
            throw new NonRetryableError("payload is not valid for its content type", error);
        }

        var messageId = delivery.MessageId;
        return new Message<T>(
            messageId,
            body,
            data,
            delivery.ContentType,
            delivery.Headers,
            (int)delivery.Attempt,
            delivery.GroupId,
            ct => SettleAsync(state, "acked", async () =>
                await Management.AckMessageAsync(transport, queue, messageId, ct, attempts: 5).ConfigureAwait(false)),
            (options, ct) => SettleAsync(state, "nacked", async () =>
            {
                var response = await Management.NackMessageAsync(
                    transport, queue, messageId, options ?? new NackOptions(), ct, attempts: 5).ConfigureAwait(false);
                if (!response) throw new KarizError(KarizErrorCode.FailedPrecondition, "the message is not in flight");
            }),
            async ct =>
            {
                string status;
                lock (state) status = state.Status;
                if (status != "open")
                {
                    throw new KarizError(KarizErrorCode.FailedPrecondition, $"the message was already {status}");
                }
                var response = await Management.ExtendMessageLeaseAsync(transport, queue, messageId, ct, attempts: 5)
                    .ConfigureAwait(false);
                if (!response.Accepted)
                {
                    throw new KarizError(
                        KarizErrorCode.FailedPrecondition, "the message is not in flight or its lease has expired");
                }
            });
    }

    private Task<LeaseResult> ExtendByMessageIdAsync(string messageId, CancellationToken ct = default) =>
        Management.ExtendMessageLeaseAsync(transport, queue, messageId, ct, attempts: 5);

    /// <summary>Automatic settlement; failures are reported, not thrown to the handler loop.</summary>
    private async Task AckInBackgroundAsync(QueueProto.Delivery delivery)
    {
        var state = new DeliveryState();
        try
        {
            await SettleAsync(state, "acked", () =>
                Management.AckMessageAsync(transport, queue, delivery.MessageId, attempts: 5))
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            Report(error);
        }
    }

    private async Task NackInBackgroundAsync(
        QueueProto.Delivery delivery, bool retryable, string errorCode, string errorMessage)
    {
        var state = new DeliveryState();
        try
        {
            await SettleAsync(state, "nacked", async () =>
            {
                var accepted = await Management.NackMessageAsync(
                    transport, queue, delivery.MessageId,
                    new NackOptions(Retryable: retryable, ErrorCode: errorCode, ErrorMessage: errorMessage),
                    attempts: 5).ConfigureAwait(false);
                if (!accepted)
                {
                    Report(new KarizError(KarizErrorCode.FailedPrecondition, "the message is not in flight"));
                }
            }).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            Report(error);
        }
    }

    private sealed class LeaseKeeper
    {
        private readonly Func<CancellationToken, Task<bool>> extend;
        private readonly int leaseMs;
        private readonly Action<Exception> onError;
        private readonly Action onLost;
        private CancellationTokenSource? timerCts;
        private long expiresAt;
        private int stopped;

        internal LeaseKeeper(
            Func<CancellationToken, Task<bool>> extend,
            int leaseMs,
            Action<Exception> onError,
            Action onLost)
        {
            this.extend = extend;
            this.leaseMs = leaseMs;
            this.onError = onError;
            this.onLost = onLost;
            expiresAt = Environment.TickCount64 + leaseMs;
            Schedule();
        }

        private void Schedule()
        {
            var wait = Math.Max(500, (int)(expiresAt - leaseMs / 3 - Environment.TickCount64));
            var cts = new CancellationTokenSource();
            timerCts = cts;
            _ = TickAsync(wait, cts.Token);
        }

        private async Task TickAsync(int wait, CancellationToken ct)
        {
            try
            {
                await Task.Delay(wait, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            if (Volatile.Read(ref stopped) != 0) return;
            try
            {
                var accepted = await extend(ct).ConfigureAwait(false);
                if (Volatile.Read(ref stopped) != 0) return;
                if (!accepted)
                {
                    onLost();
                    return;
                }
                expiresAt += leaseMs;
            }
            catch (Exception error)
            {
                if (Volatile.Read(ref stopped) != 0) return;
                onError(GrpcErrors.FromGrpc(error));
            }
            if (Volatile.Read(ref stopped) == 0) Schedule();
        }

        internal void Stop()
        {
            if (Interlocked.Exchange(ref stopped, 1) != 0) return;
            var cts = timerCts;
            timerCts = null;
            cts?.Cancel();
            cts?.Dispose();
        }
    }
}
