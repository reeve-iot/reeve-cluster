using System.Diagnostics.CodeAnalysis;

namespace Reeve.Cluster;

/// <summary>
/// Makes a caller-supplied string safe to write into a log message: a carriage return or a line feed is written as
/// its escape (<c>\r</c>, <c>\n</c>), so a key or a replica id cannot start a forged log line in a text sink.
/// </summary>
internal static class LogText
{
    /// <remarks>
    /// Always ends in <see cref="string.Replace(string, string)"/>, which returns the same instance when there is
    /// nothing to replace; a shortcut around it would hide the sanitising from static analysis.
    /// </remarks>
    [return: NotNullIfNotNull(nameof(value))]
    public static string? Safe(string? value) => value?.Replace("\r", "\\r").Replace("\n", "\\n");
}
