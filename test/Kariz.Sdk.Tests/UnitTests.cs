using System.Text;
using System.Text.Json;
using Grpc.Core;
using Kariz.Sdk.Services.Queue;
using Kariz.Sdk.Transport;
using Xunit;

namespace Kariz.Sdk.Tests;

public class CodecTests
{
    [Fact]
    public void RoundTripsJsonTextAndBytes()
    {
        var json = Codec.Encode(new { to = "a@b.c" });
        Assert.Equal("application/json", json.ContentType);
        Assert.Equal("a@b.c", Codec.Decode<JsonElement>(json.Payload, json.ContentType).GetProperty("to").GetString());

        var text = Codec.Encode("hello");
        Assert.Equal("text/plain; charset=utf-8", text.ContentType);
        Assert.Equal("hello", Codec.Decode<string>(text.Payload, text.ContentType));

        var bytes = Codec.Encode(new byte[] { 1, 2, 3 });
        Assert.Equal("application/octet-stream", bytes.ContentType);
        Assert.Equal(new byte[] { 1, 2, 3 }, Codec.Decode<byte[]>(bytes.Payload, bytes.ContentType));

        var suffix = Codec.Decode<JsonElement>(Encoding.UTF8.GetBytes("{\"a\":1}"), "application/vnd.test+json");
        Assert.Equal(1, suffix.GetProperty("a").GetInt32());
    }

    [Fact]
    public void RejectsNullOrNonSerializableOrTooLargeData()
    {
        var circular = new Circular();
        circular.Self = circular;
        Assert.Throws<KarizError>(() => Codec.Encode(null));
        Assert.Throws<KarizError>(() => Codec.Encode(circular));
        var error = Assert.Throws<KarizError>(() => Codec.Encode(new byte[5_000_001]));
        Assert.Equal(KarizErrorCode.PayloadTooLarge, error.Code);
        Assert.Contains("payload", error.Message);
    }

    private sealed class Circular
    {
        public Circular? Self { get; set; }
    }
}

public class ParseTargetTests
{
    [Theory]
    [InlineData("kariz.net:443", "https://kariz.net:443", true)]
    [InlineData("kariz.net", "https://kariz.net:443", true)]
    [InlineData("localhost:3002", "http://localhost:3002", false)]
    [InlineData("https://localhost:3002/", "https://localhost:3002", true)]
    [InlineData("http://example.com", "http://example.com:80", false)]
    [InlineData("[::1]:5001", "http://[::1]:5001", false)]
    public void UsesTlsExceptForLocalAddresses(string input, string expectedEndpoint, bool expectedSecure)
    {
        var result = RpcTransport.ParseTarget(input);
        Assert.Equal(expectedEndpoint, result.Endpoint);
        Assert.Equal(expectedSecure, result.Secure);
    }

    [Fact]
    public void RejectsEmptyUrl()
    {
        var error = Assert.Throws<KarizError>(() => RpcTransport.ParseTarget("  "));
        Assert.Equal(KarizErrorCode.InvalidArgument, error.Code);
    }
}

public class KarizTests
{
    [Fact]
    public async Task RequiresAnApiKeyAndAValidQueueName()
    {
        var saved = Environment.GetEnvironmentVariable("KARIZ_API_KEY");
        Environment.SetEnvironmentVariable("KARIZ_API_KEY", null);
        try
        {
            var error = Assert.Throws<KarizError>(() => new KarizClient());
            Assert.Equal(KarizErrorCode.Unauthenticated, error.Code);
            Assert.Contains("apiKey", error.Message);
        }
        finally
        {
            Environment.SetEnvironmentVariable("KARIZ_API_KEY", saved);
        }

        await using var client = new KarizClient(new KarizOptions(ApiKey: "krz_test", Url: "localhost:1"));
        var badName = Assert.Throws<KarizError>(() => client.Queue("bad name"));
        Assert.Equal(KarizErrorCode.InvalidArgument, badName.Code);
        Assert.Equal("welcome-emails", client.Queue("welcome-emails").Name);
    }

    [Fact]
    public async Task ReadsApiKeyFromEnvironment()
    {
        var saved = Environment.GetEnvironmentVariable("KARIZ_API_KEY");
        Environment.SetEnvironmentVariable("KARIZ_API_KEY", "krz_from_env");
        try
        {
            await using var client = new KarizClient(new KarizOptions(Url: "localhost:1"));
            Assert.Equal("welcome", client.Queue("welcome").Name);
        }
        finally
        {
            Environment.SetEnvironmentVariable("KARIZ_API_KEY", saved);
        }
    }
}

public class RoutineDisconnectTests
{
    [Theory]
    [InlineData("unavailable", 3_600_000, true)]
    [InlineData("unknown", 20_000, true)]
    [InlineData("timeout", 20_000, true)]
    [InlineData("unavailable", 500, false)]
    [InlineData("permission_denied", 3_600_000, false)]
    [InlineData("invalid_argument", 3_600_000, false)]
    public void IsQuietOnlyForAConnectionThatLivedAWhile(string code, long livedMs, bool expected)
    {
        Assert.Equal(expected, ConsumerWorker<object>.IsRoutineDisconnect(code, livedMs));
    }
}

public class ValidationTests
{
    private static KarizClient CreateClient() => new(new KarizOptions(ApiKey: "krz_test", Url: "localhost:1"));

    [Fact]
    public async Task RejectsBadArgumentsBeforeAnyRequestIsMade()
    {
        await using var client = CreateClient();
        var queue = client.Queue("checks");

        await AssertInvalid(() => queue.UpdateAsync(new UpdateQueueOptions()));
        await AssertInvalid(() => queue.UpdateAsync(new UpdateQueueOptions(MaxAttempts: 0)));
        await AssertInvalid(() => queue.UpdateAsync(new UpdateQueueOptions(VisibilityTimeoutSeconds: 43_201)));
        await AssertInvalid(() => queue.UpdateAsync(new UpdateQueueOptions(Status: QueueStatus.Deleting)));
        await AssertInvalid(() => queue.RedriveAsync(Array.Empty<string>()));
        await AssertInvalid(() => queue.AckAsync(""));
        await AssertInvalid(() => queue.DeadLetterAsync(new string('x', 256)));
        await AssertInvalid(async () =>
        {
            await foreach (var _ in queue.DeadLettersAsync(new ListOptions(PageSize: 101))) { }
        });
        await AssertInvalid(async () =>
        {
            await foreach (var _ in client.QueuesAsync(new ListOptions(PageSize: 101))) { }
        });
        await AssertInvalid(() => queue.SendAsync("a", new SendOptions(DelaySeconds: 10, ScheduledAt: DateTimeOffset.UtcNow)));
        Assert.Equal(KarizErrorCode.InvalidArgument,
            Assert.Throws<KarizError>(() => queue.Consume<object>(_ => Task.CompletedTask, new ConsumeOptions(Prefetch: 0))).Code);
        Assert.Equal(KarizErrorCode.InvalidArgument,
            Assert.Throws<KarizError>(() => queue.Consume<object>(_ => Task.CompletedTask, new ConsumeOptions(LeaseDurationSeconds: 0))).Code);
    }

    private static async Task AssertInvalid(Func<Task> action)
    {
        var error = await Assert.ThrowsAsync<KarizError>(action);
        Assert.Equal(KarizErrorCode.InvalidArgument, error.Code);
    }
}

public class GrpcErrorTests
{
    [Fact]
    public void MapsRpcExceptionsToKarizErrors()
    {
        var error = GrpcErrors.FromGrpc(new RpcException(new Status(StatusCode.PermissionDenied, "scope missing")));
        Assert.Equal(KarizErrorCode.PermissionDenied, error.Code);
        Assert.Equal("permission_denied", error.CodeName);
        Assert.Equal("scope missing", error.Message);

        var deadline = GrpcErrors.FromGrpc(new RpcException(new Status(StatusCode.DeadlineExceeded, "slow")));
        Assert.Equal(KarizErrorCode.Timeout, deadline.Code);

        var karizError = new KarizError(KarizErrorCode.AlreadyExists, "exists");
        Assert.Same(karizError, GrpcErrors.FromGrpc(karizError));
    }
}
