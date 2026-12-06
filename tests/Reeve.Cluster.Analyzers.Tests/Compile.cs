using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Reeve.Cluster.Analyzers;

namespace Analyzers;

internal static class Compile
{
    private static readonly CSharpParseOptions Parse = new(LanguageVersion.Latest);

    private static readonly CSharpCompilationOptions Library = new(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable);

    private static readonly Lazy<MetadataReference[]> Runtime = new(() =>
        [.. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator).Select(p => MetadataReference.CreateFromFile(p))]);

    public static async Task<IReadOnlyList<string>> DiagnosticsAsync(
        [StringSyntax("C#")] string source,
        bool entityFrameworkOnlyInMigrations = false,
        params (string Assembly, string Source)[] libraries)
    {
        var references = Runtime.Value.ToList();
        foreach (var (assembly, librarySource) in libraries)
        {
            var library = CSharpCompilation.Create(assembly, [CSharpSyntaxTree.ParseText(librarySource, Parse)], references, Library);
            Assert.Empty(library.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            references.Add(library.ToMetadataReference());
        }

        var compilation = CSharpCompilation.Create("Sample", [CSharpSyntaxTree.ParseText(source, Parse)], references, Library);
        Assert.Empty(compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));

        var properties = entityFrameworkOnlyInMigrations
            ? ImmutableDictionary<string, string>.Empty.Add(SymbolAnalyzer.EntityFrameworkOnlyInMigrationsProperty, "true")
            : ImmutableDictionary<string, string>.Empty;
        var options = new AnalyzerOptions([], new GlobalOptionsProvider(properties));

        var diagnostics = await compilation
            .WithAnalyzers([new SqlTextAnalyzer(), new SymbolAnalyzer()], options)
            .GetAnalyzerDiagnosticsAsync(TestContext.Current.CancellationToken);

        Assert.All(diagnostics, d => Assert.Equal(DiagnosticSeverity.Error, d.Severity));
        return [.. diagnostics.OrderBy(d => d.Location.SourceSpan.Start).Select(d => $"{d.Id}@{source[d.Location.SourceSpan.Start..d.Location.SourceSpan.End]}")];
    }

    public static async Task<IReadOnlyList<string>> IdsAsync([StringSyntax("C#")] string source, params (string Assembly, string Source)[] libraries) =>
        [.. (await DiagnosticsAsync(source, false, libraries)).Select(d => d[..d.IndexOf('@', StringComparison.Ordinal)])];

    private sealed class GlobalOptionsProvider(ImmutableDictionary<string, string> properties) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(properties);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => Options.Empty;

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => Options.Empty;
    }

    private sealed class Options(ImmutableDictionary<string, string> values) : AnalyzerConfigOptions
    {
        public static readonly Options Empty = new(ImmutableDictionary<string, string>.Empty);

        public override bool TryGetValue(string key, [NotNullWhen(true)] out string? value) => values.TryGetValue(key, out value);
    }
}
