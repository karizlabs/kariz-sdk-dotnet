namespace Kariz.Sdk;

internal static class Util
{
    /// <summary>Sleeps for <paramref name="ms"/>, returning normally when cancelled.</summary>
    internal static async Task SleepAsync(int ms, CancellationToken cancellationToken = default)
    {
        try
        {
            await Task.Delay(ms, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Cancellation is used to interrupt backoff, not to fail the caller.
        }
    }

    /// <summary>Randomizes a delay by +/-25%.</summary>
    internal static int Jitter(int ms) => (int)(ms * (0.75 + Random.Shared.NextDouble() * 0.5));
}
