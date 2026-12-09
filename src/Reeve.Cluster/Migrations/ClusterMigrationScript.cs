namespace Reeve.Cluster.Migrations;

internal sealed record ClusterMigrationScript(string Id, IReadOnlyList<string> Statements);
