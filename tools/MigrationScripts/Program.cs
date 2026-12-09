using System.Text;
using Reeve.Cluster.Migrations;
using Reeve.Cluster.MigrationScripts;

var target = args.Length > 0 ? args[0] : Path.Combine("src", "Reeve.Cluster", "Migrations", "ClusterMigrationScripts.cs");
if (!Directory.Exists(Path.GetDirectoryName(Path.GetFullPath(target))))
{
    Console.Error.WriteLine($"Run from the repository root, or pass the path of ClusterMigrationScripts.cs: {target} has no directory.");
    return 64;
}

var (createHistory, migrations) = EfMigrationCommands.Generate();
var source = new StringBuilder();
source.Append("namespace Reeve.Cluster.Migrations;\n\n");
source.Append("internal static class ClusterMigrationScripts\n{\n");
source.Append("    public static string CreateHistory { get; } =\n");
Literal(source, createHistory, 8);
source.Append(";\n\n");
source.Append("    public static IReadOnlyList<ClusterMigrationScript> Migrations { get; } =\n    [\n");
foreach (var migration in migrations)
{
    source.Append("        new(\n");
    source.Append("            \"").Append(migration.Id).Append("\",\n");
    source.Append("            [\n");
    foreach (var statement in migration.Statements)
    {
        Literal(source, statement, 16);
        source.Append(",\n");
    }

    source.Append("            ]),\n");
}

source.Append("    ];\n}\n");
File.WriteAllText(target, source.ToString());
Console.WriteLine($"wrote {migrations.Count} migration(s) to {target}");
return 0;

static void Literal(StringBuilder source, string text, int indent)
{
    var normalized = text.Replace("\r\n", "\n", StringComparison.Ordinal);
    var quotes = 3;
    while (normalized.Contains(new string('"', quotes), StringComparison.Ordinal))
    {
        quotes++;
    }

    var delimiter = new string('"', quotes);
    var pad = new string(' ', indent);
    source.Append(pad).Append(delimiter).Append('\n');
    foreach (var line in normalized.Split('\n'))
    {
        source.Append(line.Length == 0 ? string.Empty : pad + line).Append('\n');
    }

    source.Append(pad).Append(delimiter);
}
