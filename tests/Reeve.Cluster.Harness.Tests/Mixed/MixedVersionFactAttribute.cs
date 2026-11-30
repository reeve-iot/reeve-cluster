using System.Runtime.CompilerServices;

namespace Harness.Mixed;

[AttributeUsage(AttributeTargets.Method)]
public sealed class MixedVersionFactAttribute : FactAttribute
{
    public MixedVersionFactAttribute([CallerFilePath] string? sourceFilePath = null, [CallerLineNumber] int sourceLineNumber = -1)
        : base(sourceFilePath, sourceLineNumber)
    {
        if (string.IsNullOrWhiteSpace(MixedRig.OldRef))
        {
            Skip = $"Runs in the mixed-version lane: {MixedRig.OldRefVariable} names the older release.";
        }
    }
}
