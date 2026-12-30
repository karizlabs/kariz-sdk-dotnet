using System.Text.RegularExpressions;
using Google.Protobuf.WellKnownTypes;
using QueueProto = KarizQueue.V1;

namespace Kariz.Sdk.Services.Queue;

/// <summary>Options for publishing a message.</summary>
/// <param name="MessageId">Stable ID makes application-level retries idempotent. Generated when omitted.</param>
/// <param name="GroupId">Messages with the same group are delivered one at a time, in order.</param>
/// <param name="DelaySeconds">Seconds before the message may be delivered (0 to 94608000).</param>
/// <param name="ScheduledAt">Absolute delivery time; must not be combined with DelaySeconds.</param>
/// <param name="MaxAttempts">Maximum delivery attempts for this message (1 to 50).</param>
/// <param name="Headers">Custom string headers passed with the message.</param>
public sealed record SendOptions(
    string? MessageId = null,
    string? GroupId = null,
    int? DelaySeconds = null,
    DateTimeOffset? ScheduledAt = null,
    int? MaxAttempts = null,
    IReadOnlyDictionary<string, string>? Headers = null);

/// <summary>Result of publishing a message.</summary>
public sealed record SendResult(string MessageId, bool Duplicate);

/// <summary>A named KARIZ queue: publish, consume, manage and inspect dead letters.</summary>
public sealed class Queue
{
    private static readonly Regex QueueNamePattern = new("^[A-Za-z0-9._-]{1,80}$", RegexOptions.Compiled);

    private readonly QueueTransport transport;
    private readonly Action<IWorker> track;

    internal Queue(QueueTransport transport, string name, Action<IWorker> track)
    {
        if (!QueueNamePattern.IsMatch(name))
        {
            throw new KarizError(
                KarizErrorCode.InvalidArgument,
                "queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen");
        }
        this.transport = transport;
        Name = name;
        this.track = track;
    }

    public string Name { get; }

    /// <summary>Publishes JSON-serializable values, strings or byte arrays.</summary>
    public async Task<SendResult> SendAsync(object data, SendOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new SendOptions();
        if (options.DelaySeconds is not null && options.ScheduledAt is not null)
        {
            throw Management.Invalid("use DelaySeconds or ScheduledAt, not both");
        }
        if (options.DelaySeconds is < 0 or > 94_608_000)
        {
            throw Management.Invalid("delaySeconds must be from 0 to 94608000");
        }

        var (payload, contentType) = Codec.Encode(data);
        var request = new QueueProto.PublishRequest
        {
            Queue = Name,
            Payload = Google.Protobuf.ByteString.CopyFrom(payload),
            ContentType = contentType,
            MessageId = options.MessageId ?? Guid.NewGuid().ToString(),
            GroupId = options.GroupId ?? "",
            DelaySeconds = (uint)(options.DelaySeconds ?? 0),
        };
        if (options.Headers is not null)
        {
            foreach (var (key, value) in options.Headers) request.Headers[key] = value;
        }
        if (options.MaxAttempts is { } maxAttempts)
        {
            if (maxAttempts is < 1 or > 50) throw Management.Invalid("maxAttempts must be an integer from 1 to 50");
            request.MaxAttempts = (uint)maxAttempts;
        }
        if (options.ScheduledAt is { } scheduledAt)
        {
            request.ScheduledAt = Timestamp.FromDateTimeOffset(scheduledAt.ToUniversalTime());
        }

        var response = await Management.CallAsync(
            ct => transport.PublishAsync(request, ct), cancellationToken, baseDelayMs: 200)
            .ConfigureAwait(false);
        return new SendResult(response.MessageId, response.Duplicate);
    }

    /// <summary>Starts consuming messages. Dispose the returned worker or call CloseAsync during shutdown.</summary>
    /// <remarks>Without a type argument, JSON data is exposed as a <see cref="System.Text.Json.JsonElement"/>.</remarks>
    public IWorker Consume(Func<Message<object>, Task> handler, ConsumeOptions? options = null) =>
        Consume<object>(handler, options);

    /// <summary>Starts consuming messages, deserializing JSON payloads into <typeparamref name="T"/>.</summary>
    public IWorker Consume<T>(Func<Message<T>, Task> handler, ConsumeOptions? options = null)
    {
        var worker = new ConsumerWorker<T>(transport, Name, handler, options ?? new ConsumeOptions());
        track(worker);
        worker.Start();
        return worker;
    }

    /// <summary>Creates the queue explicitly. Fails with AlreadyExists when it exists. Needs queue:create.</summary>
    public Task CreateAsync(CancellationToken cancellationToken = default) =>
        Management.CreateQueueAsync(transport, Name, cancellationToken);

    /// <summary>Returns queue configuration and message counts. Needs queue:manage.</summary>
    public Task<QueueStats> InfoAsync(CancellationToken cancellationToken = default) =>
        Management.GetQueueAsync(transport, Name, cancellationToken);

    public Task<QueueInfo> UpdateAsync(UpdateQueueOptions options, CancellationToken cancellationToken = default) =>
        Management.UpdateQueueAsync(transport, Name, options, cancellationToken);

    /// <summary>While paused, nothing is delivered and sending fails. Messages stay in the queue.</summary>
    public Task PauseAsync(CancellationToken cancellationToken = default) =>
        Management.UpdateQueueAsync(transport, Name, new UpdateQueueOptions(Status: QueueStatus.Paused), cancellationToken);

    public Task ResumeAsync(CancellationToken cancellationToken = default) =>
        Management.UpdateQueueAsync(transport, Name, new UpdateQueueOptions(Status: QueueStatus.Active), cancellationToken);

    /// <summary>Starts deletion of the queue and all its messages; it finishes in the background.</summary>
    public Task DeleteAsync(CancellationToken cancellationToken = default) =>
        Management.DeleteQueueAsync(transport, Name, cancellationToken);

    public IAsyncEnumerable<DeadLetter> DeadLettersAsync(
        ListOptions? options = null, CancellationToken cancellationToken = default) =>
        Management.ListDeadLettersAsync(transport, Name, options ?? new ListOptions(), cancellationToken);

    /// <summary>Fetches one dead letter including its payload.</summary>
    public Task<DeadLetterWithData<object>> DeadLetterAsync(
        string messageId, CancellationToken cancellationToken = default) =>
        Management.GetDeadLetterAsync<object>(transport, Name, messageId, cancellationToken);

    /// <summary>Fetches one dead letter, deserializing its JSON payload into <typeparamref name="T"/>.</summary>
    public Task<DeadLetterWithData<T>> DeadLetterAsync<T>(
        string messageId, CancellationToken cancellationToken = default) =>
        Management.GetDeadLetterAsync<T>(transport, Name, messageId, cancellationToken);

    /// <summary>Gives dead-lettered messages a new set of attempts. Returns how many were redriven.</summary>
    public Task<int> RedriveAsync(RedriveOptions options, CancellationToken cancellationToken = default) =>
        Management.RedriveAsync(transport, Name, options, cancellationToken);

    /// <summary>Gives the listed dead-lettered messages a new set of attempts.</summary>
    public Task<int> RedriveAsync(IEnumerable<string> messageIds, CancellationToken cancellationToken = default) =>
        Management.RedriveAsync(transport, Name, RedriveOptions.Ids(messageIds), cancellationToken);

    /// <summary>Gives all dead-lettered messages a new set of attempts.</summary>
    public Task<int> RedriveAllAsync(CancellationToken cancellationToken = default) =>
        Management.RedriveAsync(transport, Name, RedriveOptions.AllDeadLetters(), cancellationToken);

    /// <summary>Acknowledges a message by ID from any process. Needs queue:consume.</summary>
    public Task<AckState> AckAsync(string messageId, CancellationToken cancellationToken = default) =>
        Management.AckMessageAsync(transport, Name, messageId, cancellationToken);

    /// <summary>Returns false when the message is not in flight.</summary>
    public Task<bool> NackAsync(
        string messageId, NackOptions? options = null, CancellationToken cancellationToken = default) =>
        Management.NackMessageAsync(transport, Name, messageId, options ?? new NackOptions(), cancellationToken);

    public Task<LeaseResult> ExtendLeaseAsync(string messageId, CancellationToken cancellationToken = default) =>
        Management.ExtendMessageLeaseAsync(transport, Name, messageId, cancellationToken);
}
