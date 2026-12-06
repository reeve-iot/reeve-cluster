using Microsoft.CodeAnalysis;

namespace Reeve.Cluster.Analyzers;

public static class Rules
{
    private const string Category = "Reeve.Cluster.Architecture";

    public static readonly DiagnosticDescriptor FloorWriter = new(
        "RC0001",
        "Only FloorStore sets a floor",
        "SQL that sets protocol_floor or version_floor belongs in Reeve.Cluster.Floors.FloorStore",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor TokenDraw = new(
        "RC0002",
        "Tokens are drawn through draw_token()",
        "SQL names the owned_token sequence; draw a token through reeve_cluster.draw_token()",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor FenceHistoryRead = new(
        "RC0003",
        "Only the fence record and the status read select from fence_history",
        "SQL selects from fence_history outside FenceStore.RecordSql and StatusStore.FencesSql",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor MemberStatusRead = new(
        "RC0004",
        "Only StatusStore selects from member_status",
        "SQL selects from member_status outside Reeve.Cluster.Status.StatusStore",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor BannedText = new(
        "RC0005",
        "Banned SQL or Redis command",
        "{0} is not allowed",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor BannedApi = new(
        "RC0006",
        "Banned API",
        "'{0}' is not allowed: {1}",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor EntityFrameworkOutsideMigrations = new(
        "RC0007",
        "Entity Framework Core only under Migrations",
        "'{0}' is Entity Framework Core, which this project uses only in namespace Reeve.Cluster.Migrations",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);
}
