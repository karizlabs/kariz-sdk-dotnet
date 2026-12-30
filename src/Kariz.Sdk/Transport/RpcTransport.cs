using System.Net.Http;
using System.Text.RegularExpressions;
using Grpc.Core;
using Grpc.Net.Client;

namespace Kariz.Sdk.Transport;

/// <summary>Shared gRPC connection, bearer authentication, deadlines and error mapping.</summary>
public class RpcTransport : IDisposable
{
    public const string DefaultUrl = "kariz.net:443";
    public const int DefaultTimeoutMs = 30_000;
    private const int MaxMessageBytes = 6 * 1024 * 1024;

    private readonly string apiKey;
    private readonly GrpcChannel channel;

    protected RpcTransport(string url, string apiKey)
    {
        this.apiKey = apiKey;
        var (endpoint, _) = ParseTarget(url);

#if !NET5_0_OR_GREATER
        // .NET Core 3.x downgrades cleartext HTTP/2 to HTTP/1.1 unless this switch is enabled.
        AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);
#endif
        var handler = new SocketsHttpHandler();
#if NET5_0_OR_GREATER
        handler.EnableMultipleHttp2Connections = true;
        handler.KeepAlivePingDelay = TimeSpan.FromSeconds(310);
        handler.KeepAlivePingTimeout = TimeSpan.FromSeconds(20);
#endif
        var httpClient = new HttpClient(handler);
        httpClient.DefaultRequestHeaders.UserAgent.ParseAdd("kariz-sdk-dotnet");

        channel = GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions
        {
            HttpClient = httpClient,
            DisposeHttpClient = true,
            MaxReceiveMessageSize = MaxMessageBytes,
            MaxSendMessageSize = MaxMessageBytes,
        });
    }

    /// <summary>
    /// Resolves a KARIZ endpoint into a gRPC address. TLS is used except for local
    /// addresses, unless an explicit http:// or https:// scheme is given.
    /// </summary>
    public static (string Endpoint, bool Secure) ParseTarget(string url)
    {
        var rest = url.Trim();
        string? scheme = null;
        var match = Regex.Match(rest, @"^(https?)://", RegexOptions.IgnoreCase);
        if (match.Success)
        {
            scheme = match.Groups[1].Value.ToLowerInvariant();
            rest = rest[match.Length..];
        }

        rest = rest.TrimEnd('/');
        if (rest.Length == 0) throw new KarizError(KarizErrorCode.InvalidArgument, "url is empty");

        var host = rest.StartsWith('[')
            ? rest[..(rest.IndexOf(']') + 1)]
            : rest.Split(':')[0];
        var local = host is "localhost" or "127.0.0.1" or "[::1]";
        var secure = scheme is not null ? scheme == "https" : !local;

        if (!Regex.IsMatch(rest, @":\d+$"))
        {
            rest += secure ? ":443" : ":80";
        }

        return ($"{(secure ? "https" : "http")}://{rest}", secure);
    }

    protected GrpcChannel Channel => channel;

    protected Metadata CreateMetadata() => new() { { "authorization", $"Bearer {apiKey}" } };

    protected async Task<TResponse> UnaryAsync<TRequest, TResponse>(
        Func<TRequest, CallOptions, AsyncUnaryCall<TResponse>> call,
        TRequest request,
        int timeoutMs = DefaultTimeoutMs,
        CancellationToken cancellationToken = default)
        where TRequest : class
        where TResponse : class
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(timeoutMs);
        var options = new CallOptions(
            headers: CreateMetadata(),
            deadline: DateTime.UtcNow.AddMilliseconds(timeoutMs),
            cancellationToken: cts.Token);
        return await InvokeAsync(call(request, options), cancellationToken).ConfigureAwait(false);
    }

    private static async Task<TResponse> InvokeAsync<TResponse>(
        AsyncUnaryCall<TResponse> call, CancellationToken cancellationToken)
    {
        try
        {
            return await call.ResponseAsync.ConfigureAwait(false);
        }
        catch (RpcException error) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(error.Message, error, cancellationToken);
        }
        catch (RpcException error)
        {
            throw GrpcErrors.FromGrpc(error);
        }
    }

    public void Dispose() => channel.Dispose();
}
