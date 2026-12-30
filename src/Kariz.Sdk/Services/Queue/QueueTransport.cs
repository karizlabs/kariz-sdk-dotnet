using Grpc.Core;
using Kariz.Sdk.Transport;
using QueueProto = KarizQueue.V1;

namespace Kariz.Sdk.Services.Queue;

/// <summary>Typed QueueService unary RPCs and consume stream factory.</summary>
internal sealed class QueueTransport : RpcTransport
{
    internal QueueTransport(string url, string apiKey) : base(url, apiKey)
    {
        Client = new QueueProto.QueueService.QueueServiceClient(Channel);
    }

    private QueueProto.QueueService.QueueServiceClient Client { get; }

    internal AsyncDuplexStreamingCall<QueueProto.ConsumeRequest, QueueProto.ConsumeResponse> CreateConsumeStream(
        CancellationToken cancellationToken = default)
        => Client.Consume(CreateMetadata(), cancellationToken: cancellationToken);

    internal Task<QueueProto.CreateQueueResponse> CreateQueueAsync(
        QueueProto.CreateQueueRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.CreateQueueAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.PublishResponse> PublishAsync(
        QueueProto.PublishRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.PublishAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.GetQueueResponse> GetQueueAsync(
        QueueProto.GetQueueRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.GetQueueAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.QueueInfo> UpdateQueueAsync(
        QueueProto.UpdateQueueRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.UpdateQueueAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.DeleteQueueResponse> DeleteQueueAsync(
        QueueProto.DeleteQueueRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.DeleteQueueAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.ListQueuesResponse> ListQueuesAsync(
        QueueProto.ListQueuesRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.ListQueuesAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.ListDeadLettersResponse> ListDeadLettersAsync(
        QueueProto.ListDeadLettersRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.ListDeadLettersAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.GetDeadLetterResponse> GetDeadLetterAsync(
        QueueProto.GetDeadLetterRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.GetDeadLetterAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.RedriveDeadLettersResponse> RedriveDeadLettersAsync(
        QueueProto.RedriveDeadLettersRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.RedriveDeadLettersAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.AckMessageResponse> AckMessageAsync(
        QueueProto.AckMessageRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.AckMessageAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.NackMessageResponse> NackMessageAsync(
        QueueProto.NackMessageRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.NackMessageAsync(r, o), request, cancellationToken: ct);

    internal Task<QueueProto.ExtendMessageLeaseResponse> ExtendMessageLeaseAsync(
        QueueProto.ExtendMessageLeaseRequest request, CancellationToken ct = default) =>
        UnaryAsync((r, o) => Client.ExtendMessageLeaseAsync(r, o), request, cancellationToken: ct);
}
