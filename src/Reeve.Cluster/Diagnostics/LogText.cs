namespace Reeve.Cluster;

/// <summary>
/// Makes a caller-supplied string safe to write into a log message: a carriage return or a line feed is written as
/// its escape (<c>\r</c>, <c>\n</c>), so a key or a replica id cannot start a forged log line in a text sink.
/// </summary>
internal static class LogText
{
    public static string? Safe(string? value) =>
        value is null || value.AsSpan().IndexOfAny('\r', '\n') < 0
            ? value
            : value.Replace("\r", "\\r", StringComparison.Ordinal).Replace("\n", "\\n", StringComparison.Ordinal);
}
