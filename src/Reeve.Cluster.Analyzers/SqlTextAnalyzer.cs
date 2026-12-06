using System.Collections.Immutable;
using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Reeve.Cluster.Analyzers;

[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SqlTextAnalyzer : DiagnosticAnalyzer
{
    private const RegexOptions Sql = RegexOptions.IgnoreCase | RegexOptions.CultureInvariant;

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(2);

    private const string FloorStore = "Reeve.Cluster.Floors.FloorStore";
    private const string FenceStore = "Reeve.Cluster.Membership.FenceStore";
    private const string StatusStore = "Reeve.Cluster.Status.StatusStore";

    private static readonly Regex SqlComment = new(@"--[^\n]*", RegexOptions.None, Timeout);

    private static readonly Regex SetsFloor = new(
        @"\bSET\b(?:(?!\b(?:WHERE|FROM|RETURNING)\b)[^;])*?(?<![\w.])(protocol_floor|version_floor)\s*=(?!=)",
        Sql,
        Timeout);

    private static readonly Regex OwnedTokenSequence = new(@"\bowned_token\b", Sql, Timeout);

    private static readonly Regex OwnedTokenDefinitions = new(
        @"\bCREATE\s+(OR\s+REPLACE\s+)?FUNCTION\s+reeve_cluster\.draw_token\s*\(.*?\$\$.*?\$\$|\bCREATE\s+SEQUENCE\s+reeve_cluster\.owned_token\b[^;]*;",
        Sql | RegexOptions.Singleline,
        Timeout);

    private static readonly ImmutableHashSet<string> SequenceDeclarations =
        ImmutableHashSet.Create(StringComparer.Ordinal, "HasSequence", "CreateSequence", "DropSequence");

    private static readonly Regex SelectsFenceHistory = new(@"\b(FROM|JOIN)\s+(reeve_cluster\.)?fence_history\b", Sql, Timeout);

    private static readonly Regex SelectsMemberStatus = new(@"\b(FROM|JOIN)\s+(reeve_cluster\.)?member_status\b", Sql, Timeout);

    private static readonly (string What, Regex Pattern)[] Banned =
    [
        ("A concurrent index build", new Regex(@"\bCONCURRENTLY\b|\bNpgsql:CreatedConcurrently\b", Sql, Timeout)),
        ("A session-scoped advisory lock", new Regex(@"\bpg_(try_)?advisory_lock(_shared)?\s*\(|\bpg_advisory_unlock(_all|_shared)?\s*\(", Sql, Timeout)),
        ("A Redis script", new Regex(@"^EVAL$|\bEVALSHA\b", Sql, Timeout)),
    ];

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Rules.FloorWriter, Rules.TokenDraw, Rules.FenceHistoryRead, Rules.MemberStatusRead, Rules.BannedText);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.Analyze | GeneratedCodeAnalysisFlags.ReportDiagnostics);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(
            Analyze,
            SyntaxKind.StringLiteralExpression,
            SyntaxKind.Utf8StringLiteralExpression,
            SyntaxKind.InterpolatedStringExpression);
    }

    private static void Analyze(SyntaxNodeAnalysisContext context)
    {
        var raw = TextOf(context);
        if (string.IsNullOrEmpty(raw))
        {
            return;
        }

        var text = SqlComment.Replace(raw, string.Empty);
        var owner = context.ContainingSymbol;
        var location = context.Node.GetLocation();

        if (SetsFloor.IsMatch(text) && !Symbols.IsWithinType(owner, FloorStore))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.FloorWriter, location));
        }

        if (NamesOwnedToken(context, text, owner))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.TokenDraw, location));
        }

        if (SelectsFenceHistory.IsMatch(text)
            && !Symbols.IsMember(owner, FenceStore, "RecordSql")
            && !Symbols.IsMember(owner, StatusStore, "FencesSql"))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.FenceHistoryRead, location));
        }

        if (SelectsMemberStatus.IsMatch(text) && !Symbols.IsWithinType(owner, StatusStore))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rules.MemberStatusRead, location));
        }

        foreach (var (what, pattern) in Banned)
        {
            if (pattern.IsMatch(text))
            {
                context.ReportDiagnostic(Diagnostic.Create(Rules.BannedText, location, what));
            }
        }
    }

    private static string? TextOf(SyntaxNodeAnalysisContext context) =>
        context.Node switch
        {
            LiteralExpressionSyntax literal => literal.Token.ValueText,
            InterpolatedStringExpressionSyntax interpolated =>
                context.SemanticModel.GetConstantValue(interpolated, context.CancellationToken) is { HasValue: true, Value: string constant }
                    ? constant
                    : string.Concat(interpolated.Contents.Select(part => part is InterpolatedStringTextSyntax text ? text.TextToken.ValueText : " ")),
            _ => null,
        };

    private static bool NamesOwnedToken(SyntaxNodeAnalysisContext context, string text, ISymbol? owner)
    {
        if (!OwnedTokenSequence.IsMatch(text))
        {
            return false;
        }

        if (Symbols.IsWithinNamespace(owner, Symbols.MigrationsNamespace)
            && !OwnedTokenSequence.IsMatch(OwnedTokenDefinitions.Replace(text, string.Empty)))
        {
            return false;
        }

        return !DeclaresTheSequence(context, text);
    }

    private static bool DeclaresTheSequence(SyntaxNodeAnalysisContext context, string text)
    {
        if (!string.Equals(text.Trim(), "owned_token", StringComparison.OrdinalIgnoreCase)
            || context.Node.Parent is not ArgumentSyntax { Parent: ArgumentListSyntax { Parent: InvocationExpressionSyntax invocation } })
        {
            return false;
        }

        return context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol is IMethodSymbol method
               && SequenceDeclarations.Contains(method.Name)
               && Symbols.IsNamespaceOrChild(Symbols.NamespaceOf(method.ContainingType), "Microsoft.EntityFrameworkCore");
    }
}
