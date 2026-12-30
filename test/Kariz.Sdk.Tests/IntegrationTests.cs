using System.Collections.Concurrent;
using System.Text.Json;
using Kariz.Sdk.Services.Queue;
using QueueClient = Kariz.Sdk.Services.Queue.Queue;
using QueueProto = KarizQueue.V1;
using Xunit;

namespace Kariz.Sdk.Tests;

/// <summary>Runs only when KARIZ_TEST_URL and KARIZ_TEST_KEY are configured.</summary>
public sealed class IntegrationFactAttribute : FactAttribute
{
    public IntegrationFactAttribute()
    {
        var missing = new[]
        {
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("KARIZ_TEST_URL")) ? "KARIZ_TEST_URL" : null,
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("KARIZ_TEST_KEY")) ? "KARIZ_TEST_KEY" : null,
        }.Where(x => x is not null).ToArray();
        if (missing.Length > 0)
        {
            Skip = $"Set {string.Join(" and ", missing)} to run integration tests.";
        }
    }
}

public sealed class IntegrationTests : IAsyncLifetime
{
    private readonly string url = Environment.GetEnvironmentVariable("KARIZ_TEST_URL")!;
    private readonly string key = Environment.GetEnvironmentVariable("KARIZ_TEST_KEY")!;
    private KarizClient kariz = null!;
    private QueueTransport admin = null!;
    private readonly HashSet<string> createdQueues = new(StringComparer.Ordinal);

    private static readonly ConsumeOptions Quiet = new(OnError: _ => { });
    private static string QueueName() => $"sdk-{Guid.NewGuid().ToString("N")[..8]}";

    private QueueClient NewQueue(string? name = null)
    {
        var queue = kariz.Queue(name ?? QueueName());
        createdQueues.Add(queue.Name);
        return queue;
    }

    public Task InitializeAsync()
    {
        kariz = new KarizClient(new KarizOptions(ApiKey: key, Url: url));
        admin = new QueueTransport(url, key);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await kariz.CloseAsync(2000);
        // Best-effort cleanup so repeated runs against a shared server do not leave test queues behind.
        foreach (var name in createdQueues)
        {
            try
            {
                await admin.DeleteQueueAsync(new QueueProto.DeleteQueueRequest { Queue = name });
            }
            catch (KarizError)
            {
                // The queue may not exist or deletion may already be in progress.
            }
        }
        admin.Dispose();
    }

    private static async Task WaitForAsync(Func<bool> check, int ms = 15_000)
    {
        var started = Environment.TickCount64;
        while (Environment.TickCount64 - started <= ms)
        {
            if (check()) return;
            await Task.Delay(50);
        }
        throw new TimeoutException("timed out waiting for condition");
    }

    private static async Task<T> WaitForAsync<T>(Func<T?> check, int ms = 15_000) where T : class
    {
        var started = Environment.TickCount64;
        while (Environment.TickCount64 - started <= ms)
        {
            var value = check();
            if (value is not null) return value;
            await Task.Delay(50);
        }
        throw new TimeoutException("timed out waiting for condition");
    }

    private async Task<ulong> SettledAsync(QueueClient queue)
    {
        var info = await queue.InfoAsync();
        return info.Ready + info.InFlight + info.Delayed + info.DeadLettered;
    }

    private Task<QueueProto.GetQueueResponse> StatsAsync(QueueClient queue) =>
        admin.GetQueueAsync(new QueueProto.GetQueueRequest { Queue = queue.Name });

    private Task ShortLeaseAsync(QueueClient queue) =>
        PrepareAsync(queue, visibilityTimeoutSeconds: 2);

    private async Task PrepareAsync(QueueClient queue, int visibilityTimeoutSeconds)
    {
        await queue.CreateAsync();
        await queue.UpdateAsync(new UpdateQueueOptions(VisibilityTimeoutSeconds: visibilityTimeoutSeconds));
    }

    [IntegrationFact]
    public async Task SendsJsonDeliversItAndAcknowledges()
    {
        var queue = NewQueue();
        var seen = new ConcurrentQueue<Message<object>>();
        var worker = queue.Consume(message =>
        {
            seen.Enqueue(message);
            return Task.CompletedTask;
        }, Quiet);

        var sent = await queue.SendAsync(new { to = "user@example.com" },
            new SendOptions(Headers: new Dictionary<string, string> { ["source"] = "test" }));
        Assert.False(sent.Duplicate);
        var message = await WaitForAsync(() => seen.FirstOrDefault());
        Assert.Equal("user@example.com", ((JsonElement)message.Data!).GetProperty("to").GetString());
        Assert.Equal(sent.MessageId, message.Id);
        Assert.Equal(1, message.Attempt);
        Assert.Equal("test", message.Headers["source"]);
        await worker.CloseAsync();

        var info = await StatsAsync(queue);
        Assert.Equal(0UL, info.Ready + info.InFlight + info.Delayed + info.DeadLettered);
    }

    [IntegrationFact]
    public async Task TreatsTheSameMessageIdAsDuplicate()
    {
        var queue = NewQueue();
        var first = await queue.SendAsync("a", new SendOptions(MessageId: "order-42"));
        var again = await queue.SendAsync("a", new SendOptions(MessageId: "order-42"));
        Assert.False(first.Duplicate);
        Assert.Equal(new SendResult("order-42", true), again);

        var error = await Assert.ThrowsAsync<KarizError>(() =>
            queue.SendAsync("different", new SendOptions(MessageId: "order-42")));
        Assert.Equal(KarizErrorCode.AlreadyExists, error.Code);
    }

    [IntegrationFact(Timeout = 40_000)]
    public async Task RetriesWhenHandlerThrows()
    {
        var queue = NewQueue();
        // Keep the retry fast and independent of the server's default visibility timeout.
        await PrepareAsync(queue, visibilityTimeoutSeconds: 2);
        var attempts = new ConcurrentQueue<int>();
        var worker = queue.Consume(message =>
        {
            attempts.Enqueue(message.Attempt);
            if (message.Attempt == 1) throw new Exception("boom");
            return Task.CompletedTask;
        }, Quiet);

        await queue.SendAsync(new { n = 1 });
        await WaitForAsync(() => attempts.Count >= 2 ? attempts.ToArray() : null, 30_000);
        Assert.Equal(new[] { 1, 2 }, attempts.Take(2).ToArray());
        await worker.CloseAsync();
    }

    [IntegrationFact]
    public async Task SendsNonRetryableErrorStraightToDeadLetters()
    {
        var queue = NewQueue();
        var calls = 0;
        var worker = queue.Consume(_ =>
        {
            Interlocked.Increment(ref calls);
            throw new NonRetryableError("bad input");
        }, Quiet);

        var sent = await queue.SendAsync(new { n = 1 });
        await WaitForAsync(() => Volatile.Read(ref calls) > 0);
        await Task.Delay(500);
        var dead = await admin.GetDeadLetterAsync(
            new QueueProto.GetDeadLetterRequest { Queue = queue.Name, MessageId = sent.MessageId });
        Assert.Equal("NonRetryableError", dead.Message.LastErrorCode);
        Assert.Equal("bad input", dead.Message.LastErrorMessage);
        Assert.Equal(1, Volatile.Read(ref calls));
        await worker.CloseAsync();
    }

    [IntegrationFact(Timeout = 40_000)]
    public async Task KeepsLeaseOfLongRunningHandler()
    {
        var queue = NewQueue();
        await admin.CreateQueueAsync(new QueueProto.CreateQueueRequest { Name = queue.Name });
        await admin.UpdateQueueAsync(new QueueProto.UpdateQueueRequest
        {
            Queue = queue.Name,
            VisibilityTimeoutSeconds = 3,
        });

        var calls = 0;
        var done = false;
        var worker = queue.Consume(async _ =>
        {
            Interlocked.Increment(ref calls);
            await Task.Delay(9000);
            done = true;
        }, new ConsumeOptions(LeaseDurationSeconds: 3, AutoExtendLease: true, OnError: _ => { }));

        await queue.SendAsync(new { slow = true });
        await WaitForAsync(() => done, 20_000);
        await Task.Delay(4000);
        Assert.Equal(1, Volatile.Read(ref calls));
        await worker.CloseAsync();
    }

    [IntegrationFact(Timeout = 40_000)]
    public async Task SettlesByIdAndReconnectsAfterStreamIsLost()
    {
        var queue = NewQueue();
        var handled = new ConcurrentQueue<string>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = queue.Consume(async (Message<object> message) =>
        {
            var id = ((JsonElement)message.Data!).GetProperty("id").GetString()!;
            handled.Enqueue(id);
            if (id == "first") await release.Task;
        }, Quiet);

        await queue.SendAsync(new { id = "first" });
        await WaitForAsync(() => handled.Count == 1);
        ((ConsumerWorker<object>)worker).Stream?.Dispose();
        await Task.Delay(300);
        release.SetResult();
        await queue.SendAsync(new { id = "second" });
        await WaitForAsync(() => handled.Contains("second"), 20_000);
        Assert.Equal(new[] { "first", "second" }, handled.ToArray());
        await worker.CloseAsync();

        var info = await StatsAsync(queue);
        Assert.Equal(0UL, info.Ready + info.InFlight + info.Delayed + info.DeadLettered);
    }

    [IntegrationFact]
    public async Task CloseWaitsForRunningHandlers()
    {
        var queue = NewQueue();
        var finished = false;
        var started = false;
        var worker = queue.Consume(async _ =>
        {
            started = true;
            await Task.Delay(1000);
            finished = true;
        }, Quiet);

        await queue.SendAsync(new { n = 1 });
        await WaitForAsync(() => started);
        await worker.CloseAsync();
        Assert.True(finished);
        var info = await StatsAsync(queue);
        Assert.Equal(0UL, info.Ready + info.InFlight);
    }

    [IntegrationFact(Timeout = 15_000)]
    public async Task ReportsWrongApiKey()
    {
        await using var wrong = new KarizClient(new KarizOptions(ApiKey: "krz_test_wrong", Url: url));
        var error = await Assert.ThrowsAsync<KarizError>(() => wrong.Queue(QueueName()).SendAsync("x"));
        Assert.Equal(KarizErrorCode.PermissionDenied, error.Code);
    }

    [IntegrationFact]
    public async Task CreatesInspectsUpdatesPausesAndResumesQueue()
    {
        var queue = NewQueue();
        await queue.CreateAsync();
        var exists = await Assert.ThrowsAsync<KarizError>(() => queue.CreateAsync());
        Assert.Equal(KarizErrorCode.AlreadyExists, exists.Code);

        var info = await queue.InfoAsync();
        Assert.Equal(queue.Name, info.Name);
        Assert.Equal(QueueStatus.Active, info.Status);
        Assert.Equal(0UL, info.Ready);
        Assert.Equal(0UL, info.InFlight);
        Assert.True(info.CreatedAt > DateTimeOffset.UtcNow.AddMinutes(-1));

        var updated = await queue.UpdateAsync(new UpdateQueueOptions(MaxAttempts: 5, VisibilityTimeoutSeconds: 120));
        Assert.Equal(5, updated.MaxAttempts);
        Assert.Equal(120, updated.VisibilityTimeoutSeconds);

        await queue.PauseAsync();
        Assert.Equal(QueueStatus.Paused, (await queue.InfoAsync()).Status);
        var paused = await Assert.ThrowsAsync<KarizError>(() => queue.SendAsync("x"));
        Assert.Equal(KarizErrorCode.FailedPrecondition, paused.Code);

        await queue.ResumeAsync();
        Assert.Equal(QueueStatus.Active, (await queue.InfoAsync()).Status);
        await queue.SendAsync("x");
        Assert.Equal(1UL, (await queue.InfoAsync()).Ready);

        await Assert.ThrowsAsync<KarizError>(() => queue.UpdateAsync(new UpdateQueueOptions()));
        await Assert.ThrowsAsync<KarizError>(() => queue.UpdateAsync(new UpdateQueueOptions(MaxAttempts: 99)));
    }

    [IntegrationFact]
    public async Task ListsQueuesAcrossPages()
    {
        var prefix = QueueName();
        foreach (var suffix in new[] { "a", "b", "c" }) await NewQueue($"{prefix}-{suffix}").CreateAsync();
        var found = new List<string>();
        await foreach (var queue in kariz.QueuesAsync(new ListOptions(PageSize: 2)))
        {
            if (queue.Name.StartsWith(prefix, StringComparison.Ordinal)) found.Add(queue.Name);
        }
        Assert.Equal(new[] { $"{prefix}-a", $"{prefix}-b", $"{prefix}-c" }, found.OrderBy(x => x).ToArray());
    }

    [IntegrationFact(Timeout = 30_000)]
    public async Task ListsReadsAndRedrivesDeadLetters()
    {
        var queue = NewQueue();
        var failing = true;
        var handled = new ConcurrentQueue<string>();
        var worker = queue.Consume(message =>
        {
            handled.Enqueue(message.Id);
            if (failing) throw new NonRetryableError("cannot handle this");
            return Task.CompletedTask;
        }, Quiet);

        await queue.SendAsync(new { order = 1 }, new SendOptions(MessageId: "order-1"));
        await queue.SendAsync("plain text", new SendOptions(MessageId: "order-2"));
        await WaitForAsync(() => handled.Count == 2);
        await Task.Delay(500);

        var letters = new List<string>();
        await foreach (var letter in queue.DeadLettersAsync(new ListOptions(PageSize: 1))) letters.Add(letter.MessageId);
        Assert.Equal(new[] { "order-1", "order-2" }, letters.OrderBy(x => x).ToArray());

        var one = await queue.DeadLetterAsync("order-1");
        Assert.Equal(1, ((JsonElement)one.Data!).GetProperty("order").GetInt32());
        Assert.Equal("NonRetryableError", one.LastErrorCode);
        Assert.Equal("cannot handle this", one.LastErrorMessage);
        Assert.Equal(1, one.AttemptCount);
        Assert.Equal("plain text", (await queue.DeadLetterAsync("order-2")).Data);
        var missing = await Assert.ThrowsAsync<KarizError>(() => queue.DeadLetterAsync("missing"));
        Assert.Equal(KarizErrorCode.NotFound, missing.Code);

        failing = false;
        Assert.Equal(1, await queue.RedriveAsync(new[] { "order-1" }));
        Assert.Equal(1, await queue.RedriveAllAsync());
        await WaitForAsync(() => handled.Count == 4);
        await Task.Delay(500);
        Assert.Equal(0UL, await SettledAsync(queue));
        await worker.CloseAsync();
    }

    [IntegrationFact]
    public async Task SettlesMessageByIdFromOutsideWorker()
    {
        var queue = NewQueue();
        var firstRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gates = new[] { firstRelease, secondRelease };
        var started = 0;
        var worker = queue.Consume(async _ =>
        {
            await gates[Interlocked.Increment(ref started) - 1].Task;
        }, Quiet);

        await queue.SendAsync("a", new SendOptions(MessageId: "m-ack"));
        await WaitForAsync(() => started == 1);

        var lease = await queue.ExtendLeaseAsync("m-ack");
        Assert.True(lease.Accepted);
        Assert.True(lease.LeaseUntil > DateTimeOffset.UtcNow);
        Assert.Equal(AckState.Acked, await queue.AckAsync("m-ack"));
        Assert.Equal(AckState.AlreadyAcked, await queue.AckAsync("m-ack"));
        Assert.False(await queue.NackAsync("m-ack"));
        firstRelease.SetResult();

        await queue.SendAsync("b", new SendOptions(MessageId: "m-nack"));
        await WaitForAsync(() => started == 2);
        Assert.True(await queue.NackAsync("m-nack", new NackOptions(
            Retryable: false, ErrorCode: "manual", ErrorMessage: "stopped by hand")));
        Assert.Equal("manual", (await queue.DeadLetterAsync("m-nack")).LastErrorCode);
        secondRelease.SetResult();
        var notFound = await Assert.ThrowsAsync<KarizError>(() => queue.AckAsync("missing"));
        Assert.Equal(KarizErrorCode.NotFound, notFound.Code);
        await worker.CloseAsync();
    }

    [IntegrationFact(Timeout = 30_000)]
    public async Task DeletesQueue()
    {
        var queue = NewQueue();
        await queue.CreateAsync();
        await queue.DeleteAsync();
        var started = Environment.TickCount64;
        while (Environment.TickCount64 - started <= 15_000)
        {
            try
            {
                var info = await queue.InfoAsync();
                if (info.Status != QueueStatus.Deleting && Environment.TickCount64 - started > 15_000) break;
            }
            catch (KarizError error) when (error.Code == KarizErrorCode.NotFound)
            {
                return;
            }
            await Task.Delay(300);
        }
        Assert.Fail("queue was not deleted");
    }

    [IntegrationFact(Timeout = 30_000)]
    public async Task KeepsMessageOpenAfterHandlerReturnsAndAcksFromOutside()
    {
        var queue = NewQueue();
        await ShortLeaseAsync(queue);
        var seen = new ConcurrentQueue<string>();
        var worker = queue.Consume(message =>
        {
            seen.Enqueue(message.Id);
            return Task.CompletedTask;
        }, new ConsumeOptions(AutoAck: false, AutoExtendLease: true, LeaseDurationSeconds: 2, OnError: _ => { }));

        await queue.SendAsync("one", new SendOptions(MessageId: "first"));
        await WaitForAsync(() => seen.Count == 1);

        await Task.Delay(5500);
        Assert.Equal(new[] { "first" }, seen.ToArray());
        Assert.Equal(1UL, (await StatsAsync(queue)).InFlight);

        Assert.Equal(AckState.Acked, await queue.AckAsync("first"));
        await queue.SendAsync("two", new SendOptions(MessageId: "second"));
        await WaitForAsync(() => seen.Count == 2);
        Assert.Equal(new[] { "first", "second" }, seen.ToArray());
        await queue.AckAsync("second");
        await worker.CloseAsync();
        Assert.Equal(0UL, (await StatsAsync(queue)).InFlight);
    }

    [IntegrationFact]
    public async Task HandlerCanSettleLaterWithMessageAck()
    {
        var queue = NewQueue();
        var kept = new ConcurrentQueue<Message<object>>();
        var worker = queue.Consume(message =>
        {
            kept.Enqueue(message);
            return Task.CompletedTask;
        }, new ConsumeOptions(AutoAck: false, OnError: _ => { }));

        await queue.SendAsync("a");
        var message = await WaitForAsync(() => kept.FirstOrDefault());
        await message.ExtendLeaseAsync();
        await message.AckAsync();
        await message.AckAsync();
        var error = await Assert.ThrowsAsync<KarizError>(() => message.NackAsync());
        Assert.Equal(KarizErrorCode.FailedPrecondition, error.Code);
        await Task.Delay(300);
        var info = await StatsAsync(queue);
        Assert.Equal(0UL, info.Ready + info.InFlight + info.DeadLettered);
        await worker.CloseAsync();
    }

    [IntegrationFact(Timeout = 30_000)]
    public async Task DoesNotSettleWhenHandlerThrowsAndAutoAckIsOff()
    {
        var queue = NewQueue();
        await ShortLeaseAsync(queue);
        var attempts = new ConcurrentQueue<int>();
        var errors = new ConcurrentQueue<string>();
        var worker = queue.Consume(message =>
        {
            attempts.Enqueue(message.Attempt);
            if (message.Attempt == 1) throw new Exception("boom");
            return message.AckAsync();
        }, new ConsumeOptions(AutoAck: false, LeaseDurationSeconds: 2, Prefetch: 2,
            OnError: error => errors.Enqueue(error.Message)));

        await queue.SendAsync("a");
        await WaitForAsync(() => attempts.Count == 1);
        Assert.Equal(1UL, (await StatsAsync(queue)).InFlight);
        Assert.Contains(errors, text => text.Contains("stays open"));
        await WaitForAsync(() => attempts.Count == 2, 20_000);
        Assert.Equal(new[] { 1, 2 }, attempts.ToArray());
        await worker.CloseAsync();
    }

    [IntegrationFact]
    public async Task HonoursManualSettlementInsideAutomaticHandler()
    {
        var queue = NewQueue();
        var errors = new ConcurrentQueue<string>();
        var calls = 0;
        var worker = queue.Consume(async (Message<string> message) =>
        {
            Interlocked.Increment(ref calls);
            if (message.Data == "reject")
            {
                await message.NackAsync(new NackOptions(Retryable: false, ErrorCode: "mine"));
            }
            else
            {
                await message.AckAsync();
                throw new Exception("late failure");
            }
        }, new ConsumeOptions(OnError: error => errors.Enqueue(error.Message)));

        await queue.SendAsync("reject", new SendOptions(MessageId: "r"));
        await queue.SendAsync("accept", new SendOptions(MessageId: "a"));
        await WaitForAsync(() => calls == 2);
        await Task.Delay(600);
        Assert.Equal("mine", (await queue.DeadLetterAsync("r")).LastErrorCode);
        var info = await StatsAsync(queue);
        Assert.Equal(1UL, info.DeadLettered);
        Assert.Equal(0UL, info.Ready + info.InFlight);
        Assert.Equal(2, calls);
        Assert.Contains("late failure", errors);
        await worker.CloseAsync();
    }

    [IntegrationFact(Timeout = 30_000)]
    public async Task DoesNotRenewLeaseByDefault()
    {
        var queue = NewQueue();
        await ShortLeaseAsync(queue);
        var attempts = new ConcurrentQueue<int>();
        var worker = queue.Consume(message =>
        {
            attempts.Enqueue(message.Attempt);
            return message.Attempt == 1 ? Task.CompletedTask : message.AckAsync();
        }, new ConsumeOptions(AutoAck: false, LeaseDurationSeconds: 2, Prefetch: 2, OnError: _ => { }));

        await queue.SendAsync("a");
        await WaitForAsync(() => attempts.Count == 2, 20_000);
        Assert.Equal(new[] { 1, 2 }, attempts.ToArray());
        await worker.CloseAsync();
    }
}
