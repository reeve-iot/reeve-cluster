using System.Runtime.CompilerServices;

namespace Harness.Linearizability;

[AttributeUsage(AttributeTargets.Method)]
public sealed class NightlyFactAttribute : FactAttribute
{
    public NightlyFactAttribute([CallerFilePath] string? sourceFilePath = null, [CallerLineNumber] int sourceLineNumber = -1)
        : base(sourceFilePath, sourceLineNumber)
    {
        if (Environment.GetEnvironmentVariable("REEVE_NIGHTLY") != "true")
        {
            Skip = "Runs in the nightly lane (REEVE_NIGHTLY=true).";
        }
    }
}
