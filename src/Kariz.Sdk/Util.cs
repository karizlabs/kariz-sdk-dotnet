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

    private static readonly Random Rng = new();

    private static double NextDouble()
    {
        lock (Rng) return Rng.NextDouble();
    }

    /// <summary>Randomizes a delay by +/-25%.</summary>
    internal static int Jitter(int ms) => (int)(ms * (0.75 + NextDouble() * 0.5));
}
