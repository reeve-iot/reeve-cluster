using Reeve.Cluster;

namespace Unit.Diagnostics;

public sealed class LogTextTests
{
    [Theory]
    [InlineData(null, null)]
    [InlineData("", "")]
    [InlineData("device-1", "device-1")]
    [InlineData("a\nb", "a\\nb")]
    [InlineData("a\r\nINFO forged", "a\\r\\nINFO forged")]
    public void Safe_escapes_line_breaks(string? value, string? expected) => Assert.Equal(expected, LogText.Safe(value));
}
