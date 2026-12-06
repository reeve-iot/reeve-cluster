using Microsoft.CodeAnalysis;

namespace Reeve.Cluster.Analyzers;

internal static class Symbols
{
    public const string MigrationsNamespace = "Reeve.Cluster.Migrations";

    public static bool IsWithinType(ISymbol? symbol, string typeName)
    {
        for (var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType; type is not null; type = type.ContainingType)
        {
            if (type.ToDisplayString() == typeName)
            {
                return true;
            }
        }

        return false;
    }

    public static bool IsMember(ISymbol? symbol, string typeName, string memberName) =>
        symbol is not null && symbol.Name == memberName && symbol.ContainingType?.ToDisplayString() == typeName;

    public static bool IsWithinNamespace(ISymbol? symbol, string namespaceName) =>
        IsNamespaceOrChild(NamespaceOf(symbol), namespaceName);

    public static string NamespaceOf(ISymbol? symbol) =>
        symbol switch
        {
            null => string.Empty,
            INamespaceSymbol ns => ns.ToDisplayString(),
            _ => symbol.ContainingNamespace?.ToDisplayString() ?? string.Empty,
        };

    public static bool IsNamespaceOrChild(string actual, string namespaceName) =>
        actual == namespaceName || actual.StartsWith(namespaceName + ".", StringComparison.Ordinal);
}
