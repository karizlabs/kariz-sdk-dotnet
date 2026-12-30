using System.Text;
using System.Text.Json;

namespace Kariz.Sdk.Services.Queue;

internal static class Codec
{
    internal const int MaxPayloadBytes = 5_000_000;
#if NET5_0_OR_GREATER
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
#else
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
    };
#endif

    internal static (byte[] Payload, string ContentType) Encode(object? data)
    {
        if (data is null) throw new KarizError(KarizErrorCode.InvalidArgument, "data is required");
        byte[] payload;
        string contentType;
        switch (data)
        {
            case string text:
                payload = Encoding.UTF8.GetBytes(text);
                contentType = "text/plain; charset=utf-8";
                break;
            case byte[] bytes:
                payload = bytes;
                contentType = "application/octet-stream";
                break;
            case ReadOnlyMemory<byte> memory:
                payload = memory.ToArray();
                contentType = "application/octet-stream";
                break;
            default:
                try
                {
                    payload = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(data, Json));
                }
                catch (Exception error) when (error is JsonException or NotSupportedException)
                {
                    throw new KarizError(KarizErrorCode.InvalidArgument, "data cannot be converted to JSON", error);
                }
                contentType = "application/json";
                break;
        }

        if (payload.Length > MaxPayloadBytes)
        {
            throw new KarizError(
                KarizErrorCode.PayloadTooLarge,
                $"payload is {payload.Length} bytes, the limit is {MaxPayloadBytes}");
        }

        return (payload, contentType);
    }

    internal static T? Decode<T>(byte[] payload, string contentType)
    {
        var type = contentType.Split(';')[0].Trim().ToLowerInvariant();
        if (type == "application/json" || type.EndsWith("+json", StringComparison.Ordinal))
        {
            return JsonSerializer.Deserialize<T>(payload, Json);
        }
        if (type.StartsWith("text/", StringComparison.Ordinal))
        {
            return (T)(object)Encoding.UTF8.GetString(payload);
        }
        return (T)(object)payload;
    }
}
