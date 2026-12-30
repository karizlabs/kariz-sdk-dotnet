# kariz-sdk-dotnet

The official KARIZ Queue client for .NET. Publish messages, run workers, manage queues, and inspect or redrive dead letters.

- **.NET:** .NET Core 3.1 and later (including .NET 5, 6, 7, 8, 9, 10, and future releases)
- **Transport:** gRPC with TLS; local endpoints use insecure gRPC
- **Delivery:** at least once, with retries and dead-letter support

## Install

```sh
dotnet add package Kariz.Sdk
```

## Quick start

Create a queue in KARIZ or with `queue.CreateAsync()` (requires the `queue:create` scope), then publish and consume:

```csharp
using System.Text.Json;
using Kariz.Sdk;
using Kariz.Sdk.Services.Queue;

await using var kariz = new KarizClient(new KarizOptions(ApiKey: "YOUR_KARIZ_API_KEY"));
var queue = kariz.Queue("welcome-emails");

await queue.SendAsync(new
{
    to = "user@example.com",
    template = "welcome",
});

var worker = queue.Consume(async message =>
{
    var data = (JsonElement)message.Data!;
    await SendEmailAsync(data.GetProperty("to").GetString()!);
}, new ConsumeOptions(Prefetch: 10));

// During shutdown:
await worker.CloseAsync();
await kariz.CloseAsync();
```

Replace the placeholder with your API key; never commit a real key to source control. `SendEmailAsync` represents your application code. The queue must exist before publishing or consuming.

Without a type argument, `Consume` exposes JSON payloads as `System.Text.Json.JsonElement`, text as `string`, and other content types as `byte[]`. Use the generic overload to deserialize JSON into your own type (JSON names are camelCase and matched case-insensitively; use `[JsonPropertyName]` for other names):

```csharp
public sealed record WelcomeEmail(
    [property: JsonPropertyName("to")] string To,
    [property: JsonPropertyName("template")] string Template);

var worker = queue.Consume<WelcomeEmail>(async message =>
{
    await SendEmailAsync(message.Data!.To);
});
```

`KarizClient` is the entry point (named `KarizClient` instead of `Kariz` to avoid colliding with the `Kariz` root namespace in C#). It implements `IAsyncDisposable`, so `await using` closes all workers and the connection.

## Authentication

Create an API key and configure its permissions in the KARIZ platform, then pass that key to the SDK constructor. The SDK does not create API keys or configure permissions. Assign the scopes your application needs:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

`ApiKey` defaults to the `KARIZ_API_KEY` environment variable. `Url` defaults to `KARIZ_URL`, then `KARIZ_QUEUE_URL`, then `kariz.net:443`. TLS is used unless the endpoint is local (`localhost`, `127.0.0.1`, `[::1]`), or an explicit `http://` or `https://` scheme is given.

## Publishing messages

`SendAsync` accepts JSON-serializable objects, strings, `byte[]`, or `ReadOnlyMemory<byte>`:

```csharp
var result = await queue.SendAsync(
    new { orderId = "order-42" },
    new SendOptions(
        MessageId: "order-42", // Stable ID makes application-level retries idempotent
        GroupId: "customer-7", // Messages in a group are delivered one at a time, in order
        DelaySeconds: 60, // Or use ScheduledAt: DateTimeOffset.UtcNow.AddMinutes(1)
        MaxAttempts: 5,
        Headers: new Dictionary<string, string> { ["source"] = "web" }));

Console.WriteLine($"{result.MessageId} duplicate={result.Duplicate}");
```

If omitted, `MessageId` is generated automatically. `DelaySeconds` (0–94608000) and `ScheduledAt` cannot be combined. The SDK also retries transient publish failures using the same ID.

## Consuming messages

Returning from a handler acknowledges the message. Throwing retries it; after the queue's maximum attempts, it moves to dead letters. Throw `NonRetryableError` to skip retries:

```csharp
using Kariz.Sdk;

var worker = queue.Consume(async message =>
{
    if (message.Data is null || string.IsNullOrEmpty(GetEmail(message.Data)))
    {
        throw new NonRetryableError("email is required");
    }

    await SendEmailAsync(message.Data);
}, new ConsumeOptions(
    Prefetch: 10,
    OnError: error => Console.Error.WriteLine(error)));
```

Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.Id` and `message.Attempt` to help identify deliveries. `worker.CloseAsync()` waits for running handlers (up to 30 seconds by default) and `worker.Closed` completes when the worker has stopped.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's configured visibility timeout:

```csharp
var worker = queue.Consume(async message =>
{
    await SendEmailAsync(message.Data);
}, new ConsumeOptions(
    AutoExtendLease: true,
    LeaseDurationSeconds: 60));
```

`LeaseDurationSeconds` tells the consumer when to schedule renewals; it should match the queue's `VisibilityTimeoutSeconds`. Set it to the queue's actual value when that value is not 60 seconds. Without renewal, a long-running handler may still be running when its message is delivered again.

### Manual acknowledgement

Set `AutoAck: false` to settle messages yourself. A successful or failed handler is not automatically acknowledged or rejected:

```csharp
var worker = queue.Consume(async message =>
{
    await DoWorkAsync(message.Data);
    await message.AckAsync();
    // Or: await message.NackAsync(new NackOptions(Retryable: false, ErrorCode: "bad_input"));
}, new ConsumeOptions(AutoAck: false));
```

Use `message.ExtendLeaseAsync()` to extend a message's lease once. To renew it automatically until settlement, also set `AutoExtendLease: true`. An unsettled message uses a `Prefetch` slot; if its lease expires, it can be delivered again. `worker.CloseAsync()` does not wait for messages left open.

The message methods are also available with the default `AutoAck` behavior. Calling `AckAsync` twice is harmless. If settlement is performed from another process, use the message ID:

```csharp
await queue.AckAsync(messageId);
await queue.NackAsync(messageId, new NackOptions(Retryable: false, ErrorCode: "invalid_message"));
await queue.ExtendLeaseAsync(messageId);
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```csharp
var queue = kariz.Queue("welcome-emails");

await queue.CreateAsync(); // Throws KarizError (AlreadyExists) if the queue exists
var stats = await queue.InfoAsync();
await queue.UpdateAsync(new UpdateQueueOptions(MaxAttempts: 5, VisibilityTimeoutSeconds: 120));
await queue.PauseAsync();
await queue.ResumeAsync();
await queue.DeleteAsync(); // Deletion completes in the background

await foreach (var item in kariz.QueuesAsync())
{
    Console.WriteLine($"{item.Name} {item.Status}");
}
```

`MaxAttempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `VisibilityTimeoutSeconds` (1–43200) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change. `ListOptions(PageSize: ...)` controls paging for `QueuesAsync` and `DeadLettersAsync`.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```csharp
await foreach (var dead in queue.DeadLettersAsync())
{
    Console.WriteLine($"{dead.MessageId} {dead.LastErrorMessage}");
}

var dead = await queue.DeadLetterAsync("order-42"); // Includes Data and Body
await queue.RedriveAsync(new[] { "order-42" }); // Or await queue.RedriveAllAsync()
```

`DeadLetterAsync<T>` deserializes a JSON payload into `T`. `RedriveAsync` returns the number of messages redriven.

## Errors

Errors are `KarizError` instances with `Code` (a `KarizErrorCode` enum) and `CodeName` in snake_case form, such as `permission_denied`, `invalid_argument`, `already_exists`, `payload_too_large`, `unavailable`, or `timeout`. `NonRetryableError` is thrown from handlers to dead-letter a message without retries.

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [NuGet package](https://www.nuget.org/packages/Kariz.Sdk)
- [Source code](https://github.com/karizlabs/kariz-sdk-dotnet)
