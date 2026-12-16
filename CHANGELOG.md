# Changelog

All notable changes to the `Reeve.Cluster` packages (`Reeve.Cluster.Abstractions`, `Reeve.Cluster`,
`Reeve.Cluster.Redis`, `Reeve.Cluster.EntityFrameworkCore`, `Reeve.Cluster.AspNetCore`) are documented here. The
packages follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html): a removed or renamed public member is a
major change.

## 1.3.0 - 2026-12-16

### Added

- `IClusterAsk.AskBoundedAsync(kind, key, request, timeout, takeTimeout, ownerWait, ct)` asks the owner of a key with
  two bounds. Each wait for an owner lasts at most `ownerWait`, so a key no owner serves ends `NoOwner` after it rather
  than after the kind's failover bound. Each delivery the owner has not taken within `takeTimeout` is withdrawn and ends
  `NotTaken`, so an owner that crashed inside its lease costs the take bound rather than the whole timeout. The default
  interface implementation ignores both bounds, as the one of `AskMemberAsync` with a take bound does
  ([Ask](docs/guide/primitives.md#ask)).

### Changed

- A wait for the owner of a key ends at its bound even while the owner read is still running in PostgreSQL: the read is
  cancelled and `AskAsync` ends `NoOwner`, where before a slow read could hold the call past the failover bound.
- No method of the library is above the cognitive complexity limit of 15 (Sonar rule S3776) any more. The capture, the applier, the read
  index, the owned-unit runtime, the claims, the commands, the Redis relay and the options validator are split into
  smaller methods. Behaviour and the public API are unchanged.

## 1.2.3 - 2026-12-10

### Changed

- Log calls that build their arguments use `[LoggerMessage]` methods, the join lock of the membership driver is released
  by a `using` block, and the placer sorts its open rows without a catch-all switch arm. Behaviour and the public API
  are unchanged.

## 1.2.2 - 2026-12-09

### Changed

- The remaining Sonar clean-up changes neither behaviour nor public API.

## 1.2.1 - 2026-12-09

### Changed

- Internal clean-up for the Sonar way comprehensive profile: lock fields use `System.Threading.Lock`, a late
  reconcile is awaited without an empty `catch`, and command text is walked with explicit indexes. Behaviour and the
  public API are unchanged.

## 1.2.0 - 2026-12-09

### Changed

- `Reeve.Cluster.Redis` depends on StackExchange.Redis 3.5.0 or newer (was 3.4.35).
- `Reeve.Cluster.EntityFrameworkCore` depends on `Microsoft.EntityFrameworkCore.Relational` 11.0.1 or newer (was
  11.0.0). A host that pins EF Core 11.0.0 gets a NuGet downgrade error until it raises it.

## 1.1.0 - 2026-11-30

### Security

- **The `Ask` relay can authenticate its messages.** With `ClusterRedisOptions.AskAuthenticationKey` (a shared secret of
  32 bytes or more, the same on every replica), every request message and every answer or decline record carries an
  HMAC-SHA256 over its content, the target channel, the request id and its issue time. A replica runs a handler only
  for a request that verifies, was issued within `AskAuthenticationMaxClockSkew` (30 s) and was not seen before, and a
  caller reports only an answer or decline that verifies. Before, anyone able to write to the Redis keyspace could
  make a replica run any registered `IAskHandler` and forge the answer a caller returned. Without a key the relay
  behaves as before and the start logs a warning. `AskAuthenticationPreviousKeys` rotates the key and
  `AcceptUnauthenticatedAsks` introduces it on a running fleet
  ([Redis guide](docs/guide/redis.md#authentication-and-the-trust-boundary)). The key authenticates; it does not
  encrypt.
- **The `Ask` relay bounds its inbound work.** `ClusterRedisOptions.AskMaxPayloadBytes` (1 MiB) caps a request's payload
  and an answer, and `AskMaxConcurrentRequests` (64) caps the relayed requests a process handles at once. A request over
  either limit is not taken and its caller ends `NotTaken`; an answer over the payload limit reaches the caller as a
  `HandlerError`. Before, each message started a task without bound and a payload was bounded only by Redis.
- **Wake-ups from Redis are paced.** A process passes on at most one wake-up per kind per
  `ClusterRedisOptions.RemoteWakeupMinInterval` (50 ms) and merges the rest, so a flood on the wake-up channel, forged
  or not, no longer drives back-to-back database passes. A wake-up message over 1 KiB is ignored.
- **The status endpoint refuses to serve unprotected.** Like the skip endpoint, `MapReeveClusterStatus` answers
  `403 status_endpoint_unprotected` (`ReeveClusterStatusEndpoint.Unprotected`) and reads nothing when it has neither
  authorization metadata nor a fallback policy. Chain `RequireAuthorization(...)`, or `AllowAnonymous()` to serve it
  open on purpose. **Behavior change:** an application that mapped it without either now gets `403`.
- The release workflow is split: `build` (read-only token) builds, tests and packs; `publish` (`id-token: write`,
  `nuget` environment) pushes the packages without checking out or running repository code and passes the NuGet key
  through an environment variable; `github-release` (`contents: write`) creates the release. Every action is pinned to
  a commit SHA, checkouts do not persist credentials, and Renovate keeps the pins current.

### Added

- `ClusterConfigurationReason.RedisOptionsInvalid`, for a Redis option out of range.
- The `ask` status section reports `authenticated` and `inFlight`.

## 1.0.2 - 2026-11-29

### Fixed

- A carriage return or line feed in a caller-supplied kind, key or replica id is escaped (`\r`, `\n`) before it is
  written into a log message of `IClusterAsk`, `IKeyedResources`, `IClusterCommands`, `IClusterClaims`,
  `IClusterOnce`, `IClusterSingleFlight`, `IClusterCounter` and `IClusterBudget`, so a key cannot forge a log line in
  a text sink.

## 1.0.1 - 2026-11-26

### Fixed

- The `Reeve.Cluster` package ships without a `runtimeconfig.json`.
- The XML documentation of `ReeveClusterHttpOptions.WriteError` and `ClusterHttpError` lists the status endpoint's
  `503 status_unavailable` and the skip endpoint's `403 skip_endpoint_unprotected`,
  `IClusterMigrationRunner.MigrateAsync` names the `statement_timeout` refusal, and `ClusterDiagnostics.Name` names
  only the meter.
- Documentation: the EF Core reconciler example reads through the pass's connection and transaction, Redis Cluster
  effect keys use the `RedisPrimitiveKeys` hash tags, and the readiness reasons, log levels, start checks, validation
  order and primitive outcomes match the library.

## 1.0.0 - 2026-11-25

First public release. It targets `net11.0` and PostgreSQL 18 and builds against EF Core 11 and Npgsql 11. What the
library does not guarantee is in [the architecture overview](docs/architecture.md); deployment and upgrading are in
[the operations guide](docs/operations/deployment.md).

### Membership and fencing

- Leased membership over PostgreSQL. A replica joins, activates, renews its lease and drains. It takes itself out of
  service (fences) when it cannot renew, when its row is gone or when the database moves to a new timeline, and
  rejoins on its own.
- Self-fencing with a declared bound: a local deadline, a stop budget and bounded fence steps, so no replica serves
  state the others have moved past.
- A version gate (`IClusterVersionGate`) with durable version and protocol floors, an operator command that lowers a
  floor (`IClusterFloorCommand`) and an upgrade-path guard for activation.
- Per-replica capabilities and a status registry with typed reads and application sections.

### Configuration

- A configuration log: a change written once is applied by every live replica before the write is acknowledged.
  Reconcilers apply the log per type, a read index makes reads wait for writes in flight, and a write the replicas have
  not all acknowledged within `AckTimeout` answers `202 write_unconfirmed`.
- Skips: a poison entry makes its type unavailable until an operator opens a skip, which a repair entry closes. Both
  go through the skip command and the skip endpoints.
- Capture of saved configuration entities by an EF Core interceptor, including owned and JSON-mapped changes,
  many-to-many links and database cascades. Unsafe setups are refused: a mapped write outside the cluster scope of a
  request, an unmarked bulk operation, a context with mapped types and no capture, and a mapped hub without a fence
  sink.

### Owned work

- Named singleton units and keyed resources with at most one owner whose fenced effects are accepted. A placer
  assigns them with eligibility filters and capabilities, and they move on a crash, a drain or a fence.
- Fenced transactions on a raw Npgsql connection and on a `DbContext`: the database refuses a write once another
  tenure holds the key.
- `Ask`: a request reaches the owner of a key with a typed outcome. Durable commands have a state machine, sweeps and
  an in-doubt policy.
- Convergent units and the library's own units (sweeps and retention).

### Primitives

- Claims, once-runs, single-flight, budgets, counters and held slots on PostgreSQL, each failing closed, with a
  retention sweep.
- Redis variants of claims, single-flight, budgets, counters and slots, and `FenceRedis`, an increase-only fence in
  Redis. Redis is never the authority: a lost message costs latency, not correctness. The start checks the eviction
  policy (`noeviction`) and the server version (6.2.5 or later).

### ASP.NET Core

- The readiness check, the fence middleware with its three `503` answers, request admission and drain accounting, the
  acknowledgement filter, and the read index for requests and SignalR hub invocations.
- Endpoint markers (`AllowWhenFenced`, `SkipReadIndex`) and the status and skip endpoints. A skip endpoint without
  authorization answers `403 skip_endpoint_unprotected`.

### Operations

- The `reeve_cluster` schema is created by additive EF Core migrations that `IClusterMigrationRunner` runs under an
  advisory lock. Unknown schema states fail closed.
- The start refuses a server below PostgreSQL 18, a standby, a non-zero `transaction_timeout` or `statement_timeout`,
  and a version that is not SemVer 2.0. The synchronous-replication check only warns and reads only what every role
  may read.
- Metrics, activities and logs, with a monitoring guide and a troubleshooting guide.
- `AddReeveCluster` registers all areas or only the named ones (`ClusterAreas`).
- All packages except `Reeve.Cluster.EntityFrameworkCore` are `IsAotCompatible`. The packages carry XML
  documentation, symbols and SourceLink, and depend on each other at an exact version.

### Verification

- Unit and architecture tests, plus integration and multi-replica harness tests against PostgreSQL, Redis and
  Toxiproxy in containers, with fault injection, failovers and offline restores.
- Replays of recorded failure schedules, a linearizability check of configuration reads and mixed-version runs beside
  the previous release.
