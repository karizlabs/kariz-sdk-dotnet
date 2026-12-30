using Grpc.Core;

namespace Kariz.Sdk;

/// <summary>Stable error codes reported by the SDK and the KARIZ Queue service.</summary>
public enum KarizErrorCode
{
    Unauthenticated,
    PermissionDenied,
    InvalidArgument,
    NotFound,
    AlreadyExists,
    FailedPrecondition,
    ResourceExhausted,
    Unavailable,
    Timeout,
    PayloadTooLarge,
    Closed,
    Unknown,
}

/// <summary>An error returned by KARIZ or produced by the SDK.</summary>
public sealed class KarizError : Exception
{
    public KarizError(KarizErrorCode code, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        Code = code;
    }

    public KarizErrorCode Code { get; }

    /// <summary>The code in snake_case form, as documented for the KARIZ API.</summary>
    public string CodeName => Code switch
    {
        KarizErrorCode.Unauthenticated => "unauthenticated",
        KarizErrorCode.PermissionDenied => "permission_denied",
        KarizErrorCode.InvalidArgument => "invalid_argument",
        KarizErrorCode.NotFound => "not_found",
        KarizErrorCode.AlreadyExists => "already_exists",
        KarizErrorCode.FailedPrecondition => "failed_precondition",
        KarizErrorCode.ResourceExhausted => "resource_exhausted",
        KarizErrorCode.Unavailable => "unavailable",
        KarizErrorCode.Timeout => "timeout",
        KarizErrorCode.PayloadTooLarge => "payload_too_large",
        KarizErrorCode.Closed => "closed",
        _ => "unknown",
    };

    public override string ToString() => $"KarizError ({CodeName}): {Message}";
}

/// <summary>
/// Throw this from a handler to send the message to the dead-letter state without retries.
/// </summary>
public sealed class NonRetryableError : Exception
{
    public NonRetryableError(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

internal static class GrpcErrors
{
    public static KarizError FromGrpc(Exception error)
    {
        if (error is KarizError karizError) return karizError;
        if (error is RpcException rpc)
        {
            var code = rpc.StatusCode switch
            {
                StatusCode.Unauthenticated => KarizErrorCode.Unauthenticated,
                StatusCode.PermissionDenied => KarizErrorCode.PermissionDenied,
                StatusCode.InvalidArgument => KarizErrorCode.InvalidArgument,
                StatusCode.NotFound => KarizErrorCode.NotFound,
                StatusCode.AlreadyExists => KarizErrorCode.AlreadyExists,
                StatusCode.FailedPrecondition => KarizErrorCode.FailedPrecondition,
                StatusCode.ResourceExhausted => KarizErrorCode.ResourceExhausted,
                StatusCode.Unavailable => KarizErrorCode.Unavailable,
                StatusCode.DeadlineExceeded => KarizErrorCode.Timeout,
                _ => KarizErrorCode.Unknown,
            };
            var message = string.IsNullOrEmpty(rpc.Status.Detail) ? rpc.Message : rpc.Status.Detail;
            return new KarizError(code, message, rpc);
        }

        return new KarizError(KarizErrorCode.Unknown, error.Message, error);
    }

    public static bool IsRetriable(KarizErrorCode code) =>
        code is KarizErrorCode.Unavailable or KarizErrorCode.PermissionDenied;
}
