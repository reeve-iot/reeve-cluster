# Contributing

Thanks for helping with reeve-cluster. Bug reports and pull requests are welcome.

## Building

You need the .NET 11 SDK. The integration tests also need Docker, and the linearizability checker needs Go.

```bash
dotnet build Reeve.Cluster.slnx -c Release
```

## Testing

```bash
dotnet test tests/Reeve.Cluster.Tests -c Release --no-build              # unit tests
dotnet test tests/Reeve.Cluster.ArchitectureTests -c Release --no-build  # rules on the compiled assemblies
dotnet test tests/Reeve.Cluster.Analyzers.Tests -c Release --no-build     # the build's source and SQL rules
```

These three projects need nothing else and are what every pull request runs. The integration and multi-replica
harness tests start PostgreSQL, Redis, Toxiproxy and nginx in containers, so they need Docker and about 4 GB of
memory. Run a narrow `--filter` locally; the `Integration` workflow runs the whole suite nightly and before every
release. The [testing guide](docs/development/testing.md) describes the lanes, the harness and the environment
variables.

## Public API

Each shipped package lists its public surface in `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` next to its
project file. Put new or changed public members in `PublicAPI.Unshipped.txt` (the RS0016 code fix writes the line).
A removed member keeps its `PublicAPI.Shipped.txt` line and gets a `*REMOVED*` line in `PublicAPI.Unshipped.txt`.
Details are in [Building and releasing](docs/development/building-and-releasing.md#public-api-baselines).

## Pull requests

Open pull requests against `main`. The `CI` workflow builds the solution, runs the unit, architecture and analyzer tests and
runs the Go tests of the linearizability checker. Add a CHANGELOG entry for a change users will notice.

CodeRabbit reviews a pull request once, when it is opened against `main` or a `release/` branch. Later pushes are not
reviewed automatically: comment `@coderabbitai review` to review the commits since the last review, or
`@coderabbitai full review` to review the whole change again. Renovate's pull requests are skipped. Its settings live
in `.coderabbit.yaml`.

Each job runs only when a path it depends on changed: a change to the documentation alone runs neither, and a change to
`src/` alone skips the checker's tests. The `changes` job in `ci.yml` lists the paths behind each job; when a job
starts reading files from a new place, add that place to its list. A change to `ci.yml` runs every job, and so does a
run started by hand. A push to `main` is compared with the last green run on `main`, so areas changed by a run that was
replaced or failed are tested by the next one. A job that is left out is skipped, which does not block a merge. The
SonarQube Cloud analysis runs inside `build-and-test` and is left out with it, so a change to any workflow file or to
`renovate.json`, which the analysis reads, runs that job. The `Integration` workflow is not filtered: it runs nightly,
by hand and before a release. Moving or deleting the root `README.md`, which `dotnet pack` includes, is not caught. A
README inside `samples/` belongs to its sample and runs the job.

## Releasing

1. Set `<Version>` in `Directory.Build.props`, add the version's section to `CHANGELOG.md` and move the
   `PublicAPI.Unshipped.txt` lines into `PublicAPI.Shipped.txt`.
2. Merge to `main`.
3. Push the tag `vX.Y.Z`.

The `Release` workflow runs the `Integration` workflow, then builds, tests and packs with the version taken from the
tag, publishes the packages to nuget.org through trusted publishing and creates the GitHub Release with the version's
CHANGELOG section.
