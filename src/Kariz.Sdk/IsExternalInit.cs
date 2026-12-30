#if !NET5_0_OR_GREATER
namespace System.Runtime.CompilerServices
{
    // Required for init-only properties on frameworks before .NET 5.
    internal static class IsExternalInit
    {
    }
}
#endif
