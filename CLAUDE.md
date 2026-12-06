# CLAUDE.md

This file guides Claude Code and contributors working in this repository. [README.md](README.md) introduces the
library, [CONTRIBUTING.md](CONTRIBUTING.md) covers building, tests, pull requests and releases, and
[docs/development/](docs/development/README.md) holds the contributor guides.

## What this repository is

Reeve.Cluster: the NuGet packages that let a .NET service run as several replicas over one PostgreSQL database and
behave like a single process (membership with fencing, a configuration log, single-owner work, Ask). PostgreSQL is the
only authority and Redis is optional. The Reeve platform uses it, and so can any .NET service. Cross-repository
problems are fixed by releasing a package or raising a minimum version, never by pointing at a sibling checkout.

## Build and test

```bash
dotnet build Reeve.Cluster.slnx -c Release
dotnet test tests/Reeve.Cluster.Tests -c Release --no-build
dotnet test tests/Reeve.Cluster.ArchitectureTests -c Release --no-build
dotnet test tests/Reeve.Cluster.Analyzers.Tests -c Release --no-build
```

These three projects run on every pull request. The integration and multi-replica harness projects need Docker and
about 4 GB of memory; run a narrow `--filter` locally, because the `Integration` workflow runs the whole suite nightly
and before every release. The [testing guide](docs/development/testing.md) describes the lanes.

## Rules to read before changing code

[docs/architecture.md](docs/architecture.md) states the guarantees the code keeps, and
[building and releasing](docs/development/building-and-releasing.md) the build rules the analyzers enforce.

- The public API of every shipped package is recorded in its `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt`.
  Add new or changed members to the unshipped file and keep the shipped lines of removed ones
  ([CONTRIBUTING.md](CONTRIBUTING.md#public-api)).
- The shipped packages depend on each other at an exact version, and packing fails otherwise. Raise a dependency floor
  only for a feature the library needs, and say so in the changelog.
- The library owns the `reeve_cluster` schema and its migrations. A merged migration is never edited, and a migration
  only adds, so a build one release older keeps running against a migrated database. See
  [migrations](docs/development/migrations.md) and [upgrading](docs/operations/upgrading.md).
- Failure handling is fail-closed: a case that is rare and costly to handle ends in a named error, a fence or a
  refusal to start, never in silent wrongness (no split-brain, no double ownership, no lost acknowledged write).

## Engineering principles

Refuse rare cases instead of building mechanisms for them. The code does not have to survive every misuse: whoever
sets out to break an installation will manage it, and what matters is that the damage is noticed early and named in
plain words. Before adding a fallback, recovery path, retry, second check, compatibility shim or tolerant reader, ask
how often the case really occurs. If it is extremely rare, or only hand-crafted input reaches it, detect it, refuse it
with a clear error that says what the operator can do, and document the refusal. Stopping is a valid outcome; the
system does not have to recover from everything. When the choice is between a cheap detection with a refusal and heavy
machinery or a hopeful rescue, choose the refusal.

Source code carries no comments. Do not add any, including the explanatory comments a generated change tends to
carry: names, types and tests carry the meaning, and the documentation carries what code cannot show. The exceptions
are tool and compiler directives, doc comments on the public API of published packages, and licence headers of
vendored files.

When review finds a serious defect, fix its cause and every other place that relies on the same assumption, not only
the line that showed it. When a plan disagrees with the code, the code wins.

Never claim a build or a test passed without the output that shows it. If you could not run something, say so.

## Tests

A test proves behaviour, never a value: assert what the code does, not that a constant holds its literal or that a file
contains a line. A rule about the library's own source or SQL is a diagnostic of `src/Reeve.Cluster.Analyzers`, which
fails the build, with a test in `tests/Reeve.Cluster.Analyzers.Tests` that plants a violation; a rule about the compiled
assemblies is an architecture test over reflection. No test reads source or project files and matches a pattern. No fixed sleeps and no wall-clock assertions; use fake time, a fault
point or an awaited signal. Integration tests use real PostgreSQL and Redis in containers. The test stack is xUnit v3;
the rest is in [the testing guide](docs/development/testing.md).

## Documentation

Update the documentation a change affects in the same pull request. Describe the system as it is now, without
history. Use no internal hostnames, private addresses, home paths or credentials, in docs or anywhere else in a diff.
Do not commit plans, task lists, notes or scratch files.

## Pull requests

Open a pull request against `main` when the branch is finished and its tests pass. Push follow-up commits rather than
force-pushing during review. Leave the Claude Code session link out of pull request descriptions, comments and
reviews, and end a description written by Claude with:

`🤖 Generated with [Claude Code](https://claude.com/claude-code)`
