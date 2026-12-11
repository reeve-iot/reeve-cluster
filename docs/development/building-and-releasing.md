# Building and releasing

## Requirements

| Tool | Needed for |
|---|---|
| .NET 11 SDK | Everything. The projects target `net11.0`. |
| Docker | The integration and harness tests, which start PostgreSQL 18, Redis, Toxiproxy and nginx through Testcontainers |
| Go | The linearizability checker in `tests/linearizability-checker`, unless `REEVE_LINEARIZABILITY_CHECKER` names a built one |

## Build

```bash
dotnet build Reeve.Cluster.slnx -c Release
dotnet test tests/Reeve.Cluster.Tests -c Release --no-build              # unit tests
dotnet test tests/Reeve.Cluster.ArchitectureTests -c Release --no-build  # rules on the compiled assemblies
dotnet test tests/Reeve.Cluster.Analyzers.Tests -c Release --no-build     # the build's source and SQL rules
```

Every pull request runs these three test projects and `go test` of the linearizability checker (the `CI` workflow).
[Testing](testing.md) describes the other lanes.

Every project targets `net11.0`, set once in `Directory.Build.props`, and builds against EF Core 11 and Npgsql 11.
`dotnet tool restore` installs `dotnet-ef` from `.config/dotnet-tools.json`, for [migrations](migrations.md).

## The packages

Every project under `src/` except `Reeve.Cluster.Analyzers` is a shipped package. The tests, the sample and the harness
live outside `src/` and are not packable.

| Package | Contents |
|---|---|
| `Reeve.Cluster.Abstractions` | Interfaces and result types. No dependencies. |
| `Reeve.Cluster` | Membership with self-fencing, the configuration log, the read index, owned units, Ask, the PostgreSQL primitives and the migrations |
| `Reeve.Cluster.Redis` | Wake-ups, the Ask relay transport, Redis primitives and `FenceRedis` |
| `Reeve.Cluster.EntityFrameworkCore` | The capture interceptor and the fenced-write helper |
| `Reeve.Cluster.AspNetCore` | The readiness check, fence middleware, acknowledgement filter, read index and the skip and status endpoints |

`src/Directory.Build.props` marks each as `ReeveShippedPackage`, which turns on XML documentation, exact sibling pins,
the public API analyzer and the repository's own analyzers. Every public member needs a `///` comment (a missing one is warning CS1591). Each package
carries `lib/net11.0`, the repository `README.md`, a symbol package (`.snupkg`) and SourceLink information.
`ContinuousIntegrationBuild` is on when `CI` is `true`, as it is on GitHub Actions.

## Analyzers

Analyzer rules are warnings, and the build is expected to stay at zero warnings. `.editorconfig` sets:

| Rule | Severity | Where | Notes |
|---|---|---|---|
| CA2007 (`ConfigureAwait`) | warning | `src/` | A library must not capture the caller's synchronisation context |
| CA2007 | off | `tests/`, `samples/` | Test and host code has no context to deadlock against |
| CA1063, CA2016 | warning | everywhere | Incorrect `Dispose`; a `CancellationToken` not forwarded |
| RS0016, RS0017, RS0036, RS0037 | warning | shipped packages | Public API baselines: a symbol missing from or stale in `PublicAPI.*.txt`, missing nullability, a file without `#nullable enable` |
| CA1068, CA1062, CA1848, CA1727 | off | | Public signatures are frozen, the packages are nullable-enabled, and the library does not log at a volume that needs `LoggerMessage` |

CA2007 cannot see an `await using` declaration, which has no place for `ConfigureAwait(false)`. A file that needs one
suppresses CA2007 with a file-level `#pragma`.

### The repository's own analyzers

`src/Reeve.Cluster.Analyzers` (netstandard2.0, not packed) holds the rules about the library's own source and SQL.
`Directory.Build.targets` adds it to every shipped package as an analyzer-only project reference with
`PrivateAssets="all"`, so no package depends on it. Its diagnostics are errors and fail the build. SQL rules read every
string literal, including raw, verbatim, UTF-8 and interpolated ones, after removing `--` comments; where a rule
allows a place, the place is a type or member from the semantic model, not a file. Generated code is analysed too.

| Id | Rule | Allowed in |
|---|---|---|
| RC0001 | SQL that `SET`s `protocol_floor` or `version_floor` | `Reeve.Cluster.Floors.FloorStore` |
| RC0002 | SQL that names the `owned_token` sequence; tokens are drawn through `reeve_cluster.draw_token()` | The `draw_token` and `CREATE SEQUENCE` definitions in namespace `Reeve.Cluster.Migrations`, and the `"owned_token"` name passed to EF Core's `HasSequence`, `CreateSequence` and `DropSequence` |
| RC0003 | SQL that selects `FROM` or `JOIN` `fence_history` | `FenceStore.RecordSql` and `StatusStore.FencesSql` |
| RC0004 | SQL that selects `FROM` or `JOIN` `member_status` | `Reeve.Cluster.Status.StatusStore` |
| RC0005 | `CONCURRENTLY` and `Npgsql:CreatedConcurrently`, session-scoped advisory locks (`pg_advisory_lock`, `pg_try_advisory_lock`, their `_shared` forms and `pg_advisory_unlock*`), and the Redis commands `EVAL` and `EVALSHA` | Nowhere |
| RC0006 | Redis scripts (`LuaScript`, `LoadedLuaScript`, `ScriptEvaluate*` of StackExchange.Redis) and Npgsql's `IsCreatedConcurrently` | Nowhere |
| RC0007 | A symbol of EF Core (an assembly `Microsoft.EntityFrameworkCore*` or `Npgsql.EntityFrameworkCore*`, or namespace `Microsoft.EntityFrameworkCore`) | Namespace `Reeve.Cluster.Migrations`; the rule applies only to a project that sets `ReeveEntityFrameworkOnlyInMigrations`, which `Reeve.Cluster` does |

The analyzer is built against `Microsoft.CodeAnalysis.CSharp` 4.14, which every .NET 11 SDK compiler can load. A newer
version than the SDK's compiler would not load; the shipped packages turn CS8032, CS8033 and CS9057 into errors, so an
analyzer that does not load fails the build instead of passing it silently, and AD0001, so an analyzer that throws
does too.

### SonarQube Cloud

The `CI` workflow also uploads a SonarQube Cloud analysis when the `SONAR_TOKEN` secret is present. The project uses the
built-in **Sonar way comprehensive** quality profile for every language (C#, the Go linearizability checker and the
shell tools), and everything else about the analysis lives in
`.github/sonarqube/SonarQube.Analysis.xml`, which the scanner reads through `/s:`: the excluded migrations, coverage
settings and the rules the repository turns off. SonarQube Cloud raises only rules scoped to test code in the test
projects, the harness included.

No method may exceed a cognitive complexity of 15 (S3776). After the analysis, the job asks SonarQube Cloud for
open S3776 issues on the pull request or branch and fails if there is one; split the method rather than raising the
limit. An issue marked Accepted or False positive in SonarQube Cloud does not count, so that is the one deliberate way
past the check.

| Rule | Why it is off |
|---|---|
| S108 empty block | An empty `catch` of a named exception is the deliberate form here, and the rule asks for a comment, which the code does not carry. Swallowing a generic exception is still caught by S2486. |
| S3267 loop to LINQ | A plain loop is kept where it allocates less; the choice is not a defect. |
| S3358 nested ternary | Style only. |
| S2325 could be static | Duplicates CA1822, which the build already reports. |
| S3265 bitwise on a non-flags enum | Npgsql composes `NpgsqlDbType.Array` with an element type by bitwise or; that is its API. |
| S1994 loop counter not in the condition | Flags the `for (var attempt = 1; ; attempt++)` retry form. |
| S3871 exception type not public | Internal exceptions that never leave the assembly are deliberate. |
| S1075 hard-coded path | Flags documented default paths and URIs. |
| S2094 empty class | Flags marker types. |
| S2699 test without an assertion | Tests prove behaviour through awaited signals and shared helpers that the rule does not recognise. |
| S3236 caller information passed explicitly | A guard on a member of an argument passes the argument's name, so `ParamName` names a parameter, as S3928 asks. |
| S6667 exception not passed to the log call | An expected condition, such as a timeout the code waits for or a lost race, is logged as a sentence; its stack trace says nothing. |
| S107 too many parameters | Constructors take their injected dependencies, and internal helpers take the state they work on explicitly. A parameter object made only to lower the count adds a type without making the code clearer. |

The rule turned off in the other languages:

| Rule | Where | Why it is off |
|---|---|---|
| S7679 shell function parameters assigned to locals | shell | Style only; short functions read `$1` directly. |

A rule is turned off here, with its reason in this table, never in the SonarQube Cloud quality profile. A single
finding that is wrong, or one the code keeps on purpose, is marked as a false positive or won't fix in SonarQube Cloud.

## Public API baselines

Each shipped package lists its public surface in `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` next to its
project file, checked by `Microsoft.CodeAnalysis.PublicApiAnalyzers`.

1. New or changed public members go in `PublicAPI.Unshipped.txt`. RS0016 names the missing symbol, and its code fix
   writes the line.
2. A removed member keeps its `PublicAPI.Shipped.txt` line and gets a `*REMOVED*` line in `PublicAPI.Unshipped.txt`.
3. A release moves the `PublicAPI.Unshipped.txt` lines into `PublicAPI.Shipped.txt`.

Both files start with `#nullable enable`. The analyzer needs that line.

## Dependency floors

`Directory.Packages.props` pins every version centrally. A dependency's version is a minimum: the host's current major
at its `.0` release, so an application is not forced to upgrade to use the library. Raise one only for a feature the
library needs, and say which in the CHANGELOG.

- The migrations are an EF Core migration of an internal context, so the Npgsql EF Core provider ships with the
  library.
- `Microsoft.EntityFrameworkCore.Design` is build-time only (`PrivateAssets="all"` in `Reeve.Cluster`) and is held at
  the EF Core floor that `Npgsql.EntityFrameworkCore.PostgreSQL` brings, not at the newest patch. Above that floor the
  shipped `Reeve.Cluster.dll` references an EF Core assembly version its own dependencies do not guarantee, which
  shows as MSB3277 warnings in the Redis and ASP.NET Core projects.
- Moving to EF Core 12 means changing the EF Core, Npgsql provider and Npgsql versions in `Directory.Packages.props`
  and the Renovate cap in `renovate.json`.
- The Microsoft.Extensions.* abstractions (dependency injection, hosting, logging, options) come from the .NET 11
  shared framework, so no package depends on them.
- `Reeve.Cluster.Redis` sets `RedisMinServerVersion` to 6.2, so the analyzer suggests only commands a Redis 6.2 can
  run.
- Test-only packages (Testcontainers and the like) are never a dependency of a shipped package.

## Packing

```bash
dotnet pack Reeve.Cluster.slnx -c Release -o artifacts/nupkg /p:Version=<version>
```

The shipped packages depend on each other at the exact same version, `[X.Y.Z]`. A plain `ProjectReference` packs as
`>= X`, which would let a consumer restore `Reeve.Cluster.Redis` 1.0.0 next to `Reeve.Cluster` 1.1.0. The adapters use
core internals through `InternalsVisibleTo`, so only a matched set is safe.

`Directory.Build.targets` wraps each sibling's version in brackets after NuGet's private `_GetProjectReferenceVersions`
target collects it. `PackageReference` ranges are untouched. Because the hook runs after a private target, the
`ReeveCheckExactSiblingPins` target reads the generated nuspec and fails the pack when a `Reeve.Cluster*` dependency
is not an exact range. If that happens, a newer SDK has probably renamed the private target. Update the hook in
`Directory.Build.targets`.

## Versions

The `<Version>` line in `Directory.Build.props` is the version local builds and packs carry. The `Release` workflow
takes the published version from the tag instead: `v1.2.3` publishes `1.2.3`.

## Releasing

1. Set `<Version>` in `Directory.Build.props`, add the version's section to `CHANGELOG.md` and move the
   `PublicAPI.Unshipped.txt` lines into `PublicAPI.Shipped.txt`.
2. Merge to `main`.
3. Push the tag `vX.Y.Z`.

The `Release` workflow runs on a `v*` tag with four jobs, each one after the previous:

| Job | What it does |
|---|---|
| `tests` | Runs the `Integration` workflow ([Testing](testing.md#lanes)): the integration job and the mixed-version job against the releases `tools/previous-release.sh` names for the tag ([Mixed-version runs](testing.md#mixed-version-runs)). It does not run the nightly job. `build` waits for it. |
| `build` | Builds with the version from the tag, runs the unit and architecture tests, packs the solution and uploads the packages and the version's `CHANGELOG.md` section as artifacts. It is the only release job that runs the repository's code, and its token can only read. |
| `publish` | Runs in the `nuget` environment with `id-token: write` and nothing else. It checks nothing out: it downloads the packages and pushes them to nuget.org with trusted publishing. `NuGet/login` exchanges the workflow's OIDC token for a short-lived API key for the account in the `NUGET_USER` Actions variable, so no API key is stored; the key reaches `dotnet nuget push` through an environment variable, never through the command line's expression. |
| `github-release` | With `contents: write` only, creates the GitHub Release for the tag with the downloaded notes. It checks nothing out. |

The `nuget` environment must exist in the repository settings; protection rules on it (required reviewers, a tag
pattern) gate the push. Every action in the workflows is pinned to a full commit SHA with its version in a comment, and
Renovate (`helpers:pinGitHubActionDigests`) keeps the pins current. Checkouts set `persist-credentials: false`.

A release that deliberately breaks compatibility with its predecessor (a major version with no mixed fleet) removes the
mixed-version run from the `Integration` workflow's release path in the same change that announces it.
