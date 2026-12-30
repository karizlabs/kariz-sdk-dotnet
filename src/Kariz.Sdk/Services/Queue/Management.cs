using Kariz.Sdk.Transport;
using QueueProto = KarizQueue.V1;

namespace Kariz.Sdk.Services.Queue;

public enum QueueStatus
{
    Active,
    Paused,
    Deleting,
}

public enum AckState
{
    Acked,
    AlreadyAcked,
}

/// <summary>Configuration and identity of a queue.</summary>
public record QueueInfo(
    string Name,
    QueueStatus Status,
    int MaxAttempts,
    int VisibilityTimeoutSeconds,
    DateTimeOffset CreatedAt);

/// <summary>Queue configuration plus current message counts.</summary>
public record QueueStats(
    string Name,
    QueueStatus Status,
    int MaxAttempts,
    int VisibilityTimeoutSeconds,
    DateTimeOffset CreatedAt,
    ulong Ready,
    ulong Delayed,
    ulong InFlight,
    ulong DeadLettered) : QueueInfo(Name, Status, MaxAttempts, VisibilityTimeoutSeconds, CreatedAt);

/// <summary>Only the specified fields are changed.</summary>
public sealed record UpdateQueueOptions(
    QueueStatus? Status = null,
    int? MaxAttempts = null,
    int? VisibilityTimeoutSeconds = null);

/// <summary>Pagination options for queue and dead-letter listings.</summary>
public sealed record ListOptions(int PageSize = 0);

/// <summary>Metadata of a dead-lettered message, without its payload.</summary>
public record DeadLetter(
    string MessageId,
    string GroupId,
    string ContentType,
    ulong PayloadSize,
    IReadOnlyDictionary<string, string> Headers,
    int AttemptCount,
    int RedriveCount,
    string LastErrorCode,
    string LastErrorMessage,
    DateTimeOffset DeadLetteredAt,
    DateTimeOffset CreatedAt);

/// <summary>A dead-lettered message including its decoded data and raw body.</summary>
public sealed record DeadLetterWithData<T>(
    string MessageId,
    string GroupId,
    string ContentType,
    ulong PayloadSize,
    IReadOnlyDictionary<string, string> Headers,
    int AttemptCount,
    int RedriveCount,
    string LastErrorCode,
    string LastErrorMessage,
    DateTimeOffset DeadLetteredAt,
    DateTimeOffset CreatedAt,
    T? Data,
    byte[] Body) : DeadLetter(
        MessageId, GroupId, ContentType, PayloadSize, Headers,
        AttemptCount, RedriveCount, LastErrorCode, LastErrorMessage, DeadLetteredAt, CreatedAt);

/// <summary>Selects dead letters to redrive, by IDs or all of them.</summary>
public sealed class RedriveOptions
{
    private RedriveOptions(IReadOnlyList<string>? messageIds, bool all)
    {
        MessageIds = messageIds;
        All = all;
    }

    public IReadOnlyList<string>? MessageIds { get; }
    public bool All { get; }

    public static RedriveOptions Ids(IEnumerable<string> messageIds) => new(messageIds.ToArray(), false);

    public static RedriveOptions AllDeadLetters() => new(null, true);
}

/// <summary>Options for settling a message with a negative acknowledgement.</summary>
public sealed record NackOptions(
    bool Retryable = true,
    string? ErrorCode = null,
    string? ErrorMessage = null);

/// <summary>Result of extending a message lease by ID.</summary>
public sealed record LeaseResult(bool Accepted, DateTimeOffset LeaseUntil);

internal static class Management
{
    private const int RedriveChunk = 100;

    /// <summary>Retries transient errors with exponential backoff and jitter.</summary>
    internal static async Task<TResponse> CallAsync<TResponse>(
        Func<CancellationToken, Task<TResponse>> call,
        CancellationToken cancellationToken = default,
        int attempts = 4,
        int baseDelayMs = 200)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await call(cancellationToken).ConfigureAwait(false);
            }
            catch (KarizError error) when (GrpcErrors.IsRetriable(error.Code) && attempt < attempts)
            {
                await Util.SleepAsync(Util.Jitter(baseDelayMs * (1 << (attempt - 1))), cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    internal static void ValidateMessageId(string messageId)
    {
        if (messageId.Length is < 1 or > 255)
        {
            throw Invalid("messageId must be 1 to 255 characters");
        }
    }

    internal static int PageSize(int size, int max)
    {
        if (size < 0 || size > max)
        {
            throw Invalid($"pageSize must be an integer from 0 to {max} (0 uses the server default)");
        }
        return size;
    }

    internal static KarizError Invalid(string message) =>
        new(KarizErrorCode.InvalidArgument, message);

    internal static QueueInfo ToInfo(QueueProto.QueueInfo raw) => new(
        raw.Name,
        ToStatus(raw.Status),
        (int)raw.MaxAttempts,
        (int)raw.VisibilityTimeoutSeconds,
        DateTimeOffset.FromUnixTimeMilliseconds(raw.CreatedAtUnixMs));

    internal static QueueStatus ToStatus(string status) => status switch
    {
        "active" => QueueStatus.Active,
        "paused" => QueueStatus.Paused,
        "deleting" => QueueStatus.Deleting,
        _ => throw Invalid($"unknown queue status: {status}"),
    };

    internal static string FromStatus(QueueStatus status) => status switch
    {
        QueueStatus.Active => "active",
        QueueStatus.Paused => "paused",
        QueueStatus.Deleting => "deleting",
        _ => throw Invalid("status must be \"active\" or \"paused\""),
    };

    internal static DeadLetter ToDeadLetter(QueueProto.DeadLetter raw) => new(
        raw.MessageId,
        raw.GroupId,
        raw.ContentType,
        raw.PayloadSize,
        raw.Headers,
        (int)raw.AttemptCount,
        (int)raw.RedriveCount,
        raw.LastErrorCode,
        raw.LastErrorMessage,
        DateTimeOffset.FromUnixTimeMilliseconds(raw.DeadLetteredAtUnixMs),
        DateTimeOffset.FromUnixTimeMilliseconds(raw.CreatedAtUnixMs));

    internal static async Task CreateQueueAsync(QueueTransport transport, string name, CancellationToken ct = default)
    {
        await CallAsync(ct => transport.CreateQueueAsync(
            new QueueProto.CreateQueueRequest { Name = name }, ct), ct).ConfigureAwait(false);
    }

    internal static async Task<QueueStats> GetQueueAsync(QueueTransport transport, string name, CancellationToken ct = default)
    {
        var response = await CallAsync(ct => transport.GetQueueAsync(
            new QueueProto.GetQueueRequest { Queue = name }, ct), ct).ConfigureAwait(false);
        var info = ToInfo(response.Queue);
        return new QueueStats(
            info.Name, info.Status, info.MaxAttempts, info.VisibilityTimeoutSeconds, info.CreatedAt,
            response.Ready, response.Delayed, response.InFlight, response.DeadLettered);
    }

    internal static async Task<QueueInfo> UpdateQueueAsync(
        QueueTransport transport, string name, UpdateQueueOptions options, CancellationToken ct = default)
    {
        var request = new QueueProto.UpdateQueueRequest { Queue = name };
        if (options.Status is { } status)
        {
            if (status == QueueStatus.Deleting) throw Invalid("status must be \"active\" or \"paused\"");
            request.Status = FromStatus(status);
        }
        if (options.MaxAttempts is { } maxAttempts)
        {
            if (maxAttempts < 1 || maxAttempts > 50) throw Invalid("maxAttempts must be an integer from 1 to 50");
            request.MaxAttempts = (uint)maxAttempts;
        }
        if (options.VisibilityTimeoutSeconds is { } visibility)
        {
            if (visibility < 1 || visibility > 43_200)
            {
                throw Invalid("visibilityTimeoutSeconds must be an integer from 1 to 43200");
            }
            request.VisibilityTimeoutSeconds = (uint)visibility;
        }
        if (!request.HasStatus && !request.HasMaxAttempts && !request.HasVisibilityTimeoutSeconds)
        {
            throw Invalid("update needs at least one option");
        }

        var raw = await CallAsync(ct => transport.UpdateQueueAsync(request, ct), ct).ConfigureAwait(false);
        return ToInfo(raw);
    }

    internal static async Task DeleteQueueAsync(QueueTransport transport, string name, CancellationToken ct = default)
    {
        await CallAsync(ct => transport.DeleteQueueAsync(
            new QueueProto.DeleteQueueRequest { Queue = name }, ct), ct).ConfigureAwait(false);
    }

    internal static async IAsyncEnumerable<QueueInfo> ListQueuesAsync(
        QueueTransport transport, ListOptions options,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var size = PageSize(options.PageSize, 100);
        var pageToken = "";
        do
        {
            var response = await CallAsync(ct => transport.ListQueuesAsync(
                new QueueProto.ListQueuesRequest { PageSize = (uint)size, PageToken = pageToken }, ct), ct)
                .ConfigureAwait(false);
            foreach (var queue in response.Queues) yield return ToInfo(queue);
            pageToken = response.NextPageToken;
        } while (pageToken.Length > 0);
    }

    internal static async IAsyncEnumerable<DeadLetter> ListDeadLettersAsync(
        QueueTransport transport, string name, ListOptions options,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var size = PageSize(options.PageSize, 100);
        var pageToken = "";
        do
        {
            var response = await CallAsync(ct => transport.ListDeadLettersAsync(
                new QueueProto.ListDeadLettersRequest
                {
                    Queue = name,
                    PageSize = (uint)size,
                    PageToken = pageToken,
                }, ct), ct).ConfigureAwait(false);
            foreach (var letter in response.Messages) yield return ToDeadLetter(letter);
            pageToken = response.NextPageToken;
        } while (pageToken.Length > 0);
    }

    internal static async Task<DeadLetterWithData<T>> GetDeadLetterAsync<T>(
        QueueTransport transport, string name, string messageId, CancellationToken ct = default)
    {
        ValidateMessageId(messageId);
        var response = await CallAsync(ct => transport.GetDeadLetterAsync(
            new QueueProto.GetDeadLetterRequest { Queue = name, MessageId = messageId }, ct), ct)
            .ConfigureAwait(false);
        var letter = ToDeadLetter(response.Message);
        var body = response.Payload.ToByteArray();
        T? data;
        try
        {
            data = Codec.Decode<T>(body, letter.ContentType);
        }
        catch
        {
            data = body is T raw ? raw : default;
        }
        return new DeadLetterWithData<T>(
            letter.MessageId, letter.GroupId, letter.ContentType, letter.PayloadSize, letter.Headers,
            letter.AttemptCount, letter.RedriveCount, letter.LastErrorCode, letter.LastErrorMessage,
            letter.DeadLetteredAt, letter.CreatedAt, data, body);
    }

    /// <summary>Returns how many messages were redriven.</summary>
    internal static async Task<int> RedriveAsync(
        QueueTransport transport, string name, RedriveOptions options, CancellationToken ct = default)
    {
        var total = 0;
        if (options.All)
        {
            for (;;)
            {
                var response = await CallAsync(ct => transport.RedriveDeadLettersAsync(
                    new QueueProto.RedriveDeadLettersRequest { Queue = name, All = true }, ct), ct)
                    .ConfigureAwait(false);
                total += (int)response.Redriven;
                if (!response.HasMore || response.Redriven == 0) return total;
            }
        }

        var ids = options.MessageIds;
        if (ids is null || ids.Count == 0) throw Invalid("redrive needs at least one message ID");
        foreach (var id in ids) ValidateMessageId(id);
        for (var i = 0; i < ids.Count; i += RedriveChunk)
        {
            var chunk = ids.Skip(i).Take(RedriveChunk);
            var response = await CallAsync(ct => transport.RedriveDeadLettersAsync(
                new QueueProto.RedriveDeadLettersRequest { Queue = name, MessageIds = { chunk } }, ct), ct)
                .ConfigureAwait(false);
            total += (int)response.Redriven;
        }
        return total;
    }

    internal static async Task<AckState> AckMessageAsync(
        QueueTransport transport, string name, string messageId,
        CancellationToken ct = default, int attempts = 4)
    {
        ValidateMessageId(messageId);
        var response = await CallAsync(ct => transport.AckMessageAsync(
            new QueueProto.AckMessageRequest { Queue = name, MessageId = messageId }, ct),
            ct, attempts: attempts, baseDelayMs: 300).ConfigureAwait(false);
        return response.State switch
        {
            "acked" => AckState.Acked,
            "already_acked" => AckState.AlreadyAcked,
            _ => throw Invalid($"unknown ack state: {response.State}"),
        };
    }

    /// <summary>Returns false when the message is not in flight.</summary>
    internal static async Task<bool> NackMessageAsync(
        QueueTransport transport, string name, string messageId, NackOptions options,
        CancellationToken ct = default, int attempts = 4)
    {
        ValidateMessageId(messageId);
        var response = await CallAsync(ct => transport.NackMessageAsync(
            new QueueProto.NackMessageRequest
            {
                Queue = name,
                MessageId = messageId,
                Retryable = options.Retryable,
                ErrorCode = (options.ErrorCode ?? "").Truncate(200),
                ErrorMessage = (options.ErrorMessage ?? "").Truncate(1000),
            }, ct), ct, attempts: attempts, baseDelayMs: 300).ConfigureAwait(false);
        return response.Accepted;
    }

    internal static async Task<LeaseResult> ExtendMessageLeaseAsync(
        QueueTransport transport, string name, string messageId,
        CancellationToken ct = default, int attempts = 4)
    {
        ValidateMessageId(messageId);
        var response = await CallAsync(ct => transport.ExtendMessageLeaseAsync(
            new QueueProto.ExtendMessageLeaseRequest { Queue = name, MessageId = messageId }, ct),
            ct, attempts: attempts, baseDelayMs: 300).ConfigureAwait(false);
        return new LeaseResult(response.Accepted, DateTimeOffset.FromUnixTimeMilliseconds(response.LeaseUntilUnixMs));
    }
}

internal static class StringExtensions
{
    internal static string Truncate(this string value, int max) =>
        value.Length <= max ? value : value[..max];
}
