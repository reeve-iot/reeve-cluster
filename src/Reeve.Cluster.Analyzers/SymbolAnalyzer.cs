using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Reeve.Cluster.Analyzers;

[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SymbolAnalyzer : DiagnosticAnalyzer
{
    public const string EntityFrameworkOnlyInMigrationsProperty = "build_property.ReeveEntityFrameworkOnlyInMigrations";

    private const string Redis = "StackExchange.Redis";

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Rules.BannedApi, Rules.EntityFrameworkOutsideMigrations);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.Analyze | GeneratedCodeAnalysisFlags.ReportDiagnostics);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var entityFrameworkOnlyInMigrations =
                start.Options.AnalyzerConfigOptionsProvider.GlobalOptions.TryGetValue(EntityFrameworkOnlyInMigrationsProperty, out var value)
                && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);

            start.RegisterSyntaxNodeAction(
                node => Analyze(node, entityFrameworkOnlyInMigrations),
                SyntaxKind.IdentifierName,
                SyntaxKind.GenericName);
        });
    }

    private static void Analyze(SyntaxNodeAnalysisContext context, bool entityFrameworkOnlyInMigrations)
    {
        if (context.Node is IdentifierNameSyntax { IsVar: true } || context.Node.FirstAncestorOrSelf<UsingDirectiveSyntax>() is not null)
        {
            return;
        }

        var info = context.SemanticModel.GetSymbolInfo(context.Node, context.CancellationToken);
        var symbol = info.Symbol ?? info.CandidateSymbols.FirstOrDefault();
        if (symbol is null or INamespaceSymbol)
        {
            return;
        }

        if (symbol is IMethodSymbol { ReducedFrom: { } reduced })
        {
            symbol = reduced;
        }

        if (BannedBecause(symbol) is { } reason)
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.BannedApi, context.Node.GetLocation(), symbol.Name, reason));
        }

        if (entityFrameworkOnlyInMigrations
            && IsEntityFramework(symbol)
            && !Symbols.IsWithinNamespace(context.ContainingSymbol, Symbols.MigrationsNamespace))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.EntityFrameworkOutsideMigrations, context.Node.GetLocation(), symbol.Name));
        }
    }

    private static string? BannedBecause(ISymbol symbol)
    {
        var type = symbol as INamedTypeSymbol ?? symbol.ContainingType;
        var ns = Symbols.NamespaceOf(type ?? symbol);

        if (ns == Redis && type?.Name is "LuaScript" or "LoadedLuaScript")
        {
            return "Redis scripts are not used";
        }

        if (ns == Redis && symbol is IMethodSymbol && symbol.Name.StartsWith("ScriptEvaluate", StringComparison.Ordinal))
        {
            return "Redis scripts are not used";
        }

        if (symbol.Name.IndexOf("CreatedConcurrently", StringComparison.Ordinal) >= 0
            && (Symbols.IsNamespaceOrChild(ns, "Microsoft.EntityFrameworkCore") || Symbols.IsNamespaceOrChild(ns, "Npgsql")))
        {
            return "indexes are not built concurrently";
        }

        return null;
    }

    private static bool IsEntityFramework(ISymbol symbol)
    {
        var assembly = symbol.ContainingAssembly?.Name ?? string.Empty;
        return assembly.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.Ordinal)
               || assembly.StartsWith("Npgsql.EntityFrameworkCore", StringComparison.Ordinal)
               || Symbols.IsNamespaceOrChild(Symbols.NamespaceOf(symbol is INamedTypeSymbol ? symbol : symbol.ContainingType ?? symbol), "Microsoft.EntityFrameworkCore");
    }
}
