using System.Reflection;
using System.Text.RegularExpressions;
using Reeve.Cluster;
using Reeve.Cluster.Harness.Stimuli;

namespace Arch;

public sealed partial class StimulusTableRules
{
    private static readonly (string Row, string PointAction)[] SharedPoints =
    [
        ("AttemptHang", "AttemptOK"),
        ("LateReturn", "AttemptOK"),
        ("RenewZeroL", "RenewAnswer"),
        ("AckDone", "AckRecord"),
    ];

    private static readonly string[] TestProjects = ["Reeve.Cluster.Tests", "Reeve.Cluster.Harness.Tests", "Reeve.Cluster.IntegrationTests"];

    private static readonly Dictionary<HarnessOperation, string> Owner = new()
    {
        [HarnessOperation.PauseReplica] = "Pause",
        [HarnessOperation.ResumeReplica] = "Resume",
        [HarnessOperation.CrashReplica] = "Crash",
        [HarnessOperation.RestartReplica] = "Restart",
        [HarnessOperation.StopReplica] = "Drain1",
        [HarnessOperation.StopReplicaEarly] = "StopEarly",
        [HarnessOperation.OperatorDelete] = "OperatorDelete",
        [HarnessOperation.RaiseProtocolFloor] = "FloorRaise",
        [HarnessOperation.RestoreDatabase] = "Restore",
        [HarnessOperation.ReconcilerThrow] = "AttemptFail",
        [HarnessOperation.ReconcilerHang] = "AttemptHang",
        [HarnessOperation.ReconcilerRelease] = "LateReturn",
        [HarnessOperation.FixReconcilerFault] = "FixFault",
        [HarnessOperation.ReportFatalFault] = "FenceAny",
        [HarnessOperation.ReportFatalFaultWhileFenced] = "FaultFenced",
        [HarnessOperation.StartWrite] = "WBegin",
        [HarnessOperation.SaveInForeignTransaction] = "WSaveRefuse",
        [HarnessOperation.RollbackWrite] = "WRollback",
        [HarnessOperation.AcknowledgeAtCommit] = "AckAtCommit",
        [HarnessOperation.StartRead] = "QStart",
    };

    [Fact]
    public void The_table_names_only_catalogue_entries()
    {
        var catalogue = FaultPointCatalogue.All.ToHashSet();

        var unknown = StimulusTable.All
            .SelectMany(r => r.Points.Select(p => (r.Action, p.Point)))
            .Where(x => !catalogue.Contains(x.Point))
            .Select(x => $"{x.Action}: {x.Point.Name}")
            .ToList();

        Assert.Empty(unknown);
        Assert.Contains(StimulusTable.All, r => r.Points.Count > 0);
    }

    [Fact]
    public void A_point_of_a_row_sits_next_to_the_rows_action_or_to_no_action()
    {
        var wrong = StimulusTable.All
            .SelectMany(r => r.Points.Select(p => (Row: r.Action, p.Point)))
            .Where(x => x.Point.Action is not null
                        && x.Point.Action != x.Row
                        && !SharedPoints.Contains((x.Row, x.Point.Action)))
            .Select(x => $"{x.Row}: {x.Point.Name} sits next to {x.Point.Action}")
            .ToList();

        Assert.Empty(wrong);
    }

    [Fact]
    public void Every_action_the_code_may_emit_has_a_row()
    {
        var vocabulary = new[] { typeof(MembershipActions), typeof(LogActions) }
            .SelectMany(t => t.GetFields(BindingFlags.Public | BindingFlags.Static).Where(f => f.IsLiteral).Select(f => (string)f.GetRawConstantValue()!))
            .ToList();

        Assert.DoesNotContain(vocabulary, a => StimulusTable.Find(a) is null);
    }

    [Fact]
    public void Every_point_of_the_catalogue_that_sits_next_to_an_action_is_in_a_row_of_the_table()
    {
        var inTable = StimulusTable.All.SelectMany(r => r.Points).Select(p => p.Point).ToHashSet();

        var orphans = FaultPointCatalogue.All.Where(p => !inTable.Contains(p) && p.Action is not null).Select(p => p.Name).ToList();

        Assert.Empty(orphans);
    }

    [Fact]
    public void An_operation_is_in_the_row_of_the_action_it_performs_and_in_no_other()
    {
        var withOperation = StimulusTable.All.Where(r => r.Operation is not null).ToList();

        var wrong = withOperation
            .Where(r => !Owner.TryGetValue(r.Operation!.Value, out var owner) || owner != r.Action)
            .Select(r => $"{r.Action} performs {r.Operation}, which is {(Owner.TryGetValue(r.Operation!.Value, out var o) ? o + "'s" : "owned by no action in the rule's map")}")
            .ToList();
        var shared = withOperation
            .GroupBy(r => r.Operation!.Value)
            .Where(g => g.Count() > 1)
            .Select(g => $"{g.Key} is in {string.Join(", ", g.Select(r => r.Action))}")
            .ToList();

        Assert.Empty(wrong);
        Assert.Empty(shared);
    }

    [Fact]
    public void A_row_of_a_library_action_that_has_no_point_is_pending_or_names_the_test_that_proves_it()
    {
        var vocabulary = new[] { typeof(MembershipActions), typeof(LogActions) }
            .SelectMany(t => t.GetFields(BindingFlags.Public | BindingFlags.Static).Where(f => f.IsLiteral).Select(f => (string)f.GetRawConstantValue()!))
            .ToHashSet(StringComparer.Ordinal);
        var tests = TestNames(TestProjects.Select(Packages.Load));

        var problems = new List<string>();
        foreach (var row in StimulusTable.All.Where(r => vocabulary.Contains(r.Action) && r.Points.Count == 0))
        {
            if (row.PlacedBy is null == (row.ProvenBy is null))
            {
                problems.Add($"{row.Action}: it must name the task that builds it or the test that proves it, and not both");
            }
            else if (row.ProvenBy is not null && !tests.Contains(row.ProvenBy))
            {
                problems.Add($"{row.Action}: no test named {row.ProvenBy}");
            }
        }

        Assert.Empty(problems);
        Assert.Contains(StimulusTable.All, r => r.Points.Count == 0 && vocabulary.Contains(r.Action));
    }

    [Fact]
    public void The_search_for_a_test_finds_a_fact_and_skips_other_methods()
    {
        var names = TestNames([typeof(StimulusTableRules).Assembly]);

        Assert.Contains(nameof(The_table_names_only_catalogue_entries), names);
        Assert.DoesNotContain(nameof(TestNames), names);
        Assert.DoesNotContain(nameof(Probe.Load), names);
    }

    private static HashSet<string> TestNames(IEnumerable<Assembly> assemblies) =>
        assemblies
            .SelectMany(a => a.GetTypes())
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
            .Where(m => m.IsDefined(typeof(FactAttribute), inherit: true))
            .Select(m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

    [Fact]
    public void A_row_has_what_its_kind_needs()
    {
        var problems = new List<string>();
        foreach (var row in StimulusTable.All)
        {
            if (row.Kind == StimulusKind.Point && row.Points.Count == 0 && row.PlacedBy is null)
            {
                problems.Add($"{row.Action}: a point row with no point must name the task that adds it");
            }

            if (row.Kind == StimulusKind.Operation && row.Operation is null)
            {
                problems.Add($"{row.Action}: an operation row without an operation");
            }

            if (row.Kind == StimulusKind.Elapse && row.Advance == TimeAdvance.None)
            {
                problems.Add($"{row.Action}: a row of time says no clock");
            }

            if (row.Kind is StimulusKind.Operation or StimulusKind.Follows && row.Points.Count > 0)
            {
                problems.Add($"{row.Action}: an {row.Kind} row stands at no point");
            }
        }

        Assert.Empty(problems);
    }

    [Fact]
    public void An_entry_that_waits_for_a_task_names_a_task()
    {
        var unnamed = StimulusTable.All
            .SelectMany(r => r.Points.Select(p => p.PlacedBy).Append(r.PlacedBy))
            .Where(t => t is not null && !DottedNumber().IsMatch(t))
            .ToList();

        Assert.Empty(unnamed);
    }

    [Fact]
    public void An_entry_that_waits_for_no_task_is_backed_by_code()
    {
        var areas = FaultPointCatalogue.Areas.ToHashSet();
        var loaded = Packages.All.Select(Packages.Load).SelectMany(a => StaticFieldLoads.In(a, areas.Contains)).ToHashSet();
        var problems = new List<string>();

        foreach (var row in StimulusTable.All)
        {
            foreach (var entry in row.Points.Where(p => p.PlacedBy is null))
            {
                var field = FieldOf(entry.Point);
                if (!loaded.Contains(StaticFieldLoads.Key(field)))
                {
                    problems.Add($"{row.Action}: {entry.Point.Name} names no task, but the library never reaches {field.DeclaringType!.Name}.{field.Name}");
                }
            }

            if (row.PlacedBy is null && row.Operation is { } op && !HarnessOperations.Implemented.Contains(op))
            {
                problems.Add($"{row.Action}: {op} names no task, but the harness has no method for it");
            }
        }

        Assert.Empty(problems);
    }

    [Fact]
    public void The_scan_of_compiled_code_finds_a_field_a_method_or_a_lambda_loads_and_skips_one_only_named()
    {
        var loaded = StaticFieldLoads.In(typeof(Probe).Assembly, _ => false).ToHashSet();

        Assert.Contains(StaticFieldLoads.Key(typeof(Probe).GetField(nameof(Probe.Loaded))!), loaded);
        Assert.Contains(StaticFieldLoads.Key(typeof(Probe).GetField(nameof(Probe.LoadedInALambda))!), loaded);
        Assert.DoesNotContain(StaticFieldLoads.Key(typeof(Probe).GetField(nameof(Probe.OnlyNamed))!), loaded);
        Assert.DoesNotContain(
            StaticFieldLoads.Key(typeof(Probe).GetField(nameof(Probe.Loaded))!),
            StaticFieldLoads.In(typeof(Probe).Assembly, t => t == typeof(Probe)).ToHashSet());
    }

    private static FieldInfo FieldOf(FaultPoint point)
    {
        foreach (var area in FaultPointCatalogue.Areas)
        {
            var field = area.GetFields(BindingFlags.Public | BindingFlags.Static)
                .FirstOrDefault(f => f.FieldType == typeof(FaultPoint) && ((FaultPoint)f.GetValue(null)!).Equals(point));
            if (field is not null)
            {
                return field;
            }
        }

        throw new InvalidOperationException($"{point.Name} is in no area of the catalogue.");
    }

    private static class Probe
    {
        public static readonly object Loaded = new();
        public static readonly object LoadedInALambda = new();
        public static readonly object OnlyNamed = new();

        public static object Load() => Loaded;

        public static Func<object> Later() => () => LoadedInALambda;

        public static string Name() => nameof(OnlyNamed);
    }

    [GeneratedRegex(@"^\d+\.\d+$")]
    private static partial Regex DottedNumber();
}
