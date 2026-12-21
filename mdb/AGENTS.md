# MONGODB INTEGRATION KNOWLEDGE

## OVERVIEW

Score 11; distinct driver-policy boundary. Owns URI sanitization, topology/version discovery, schema helpers, and retries.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change client policy | `connect.go` | URI validation, option allowlist, concerns, compressors, ping |
| Change retry behavior | `retry.go` | Transient classification, bounded and unbounded backoff |
| Change version support | `version.go` | Version parsing, downgrade rejection, feature gates |
| Change topology discovery | `topo.go` | Replica-set versus sharded detection |
| Change schema inspection | `schema.go` | Collection and index specifications |
| Change sharding helpers | `sharding.go` | Shard metadata and operations |
| Change driver error classes | `errors.go` | Transient and terminal MongoDB errors |

## CONVENTIONS

- `Connect` validates then sanitizes URIs before applying MongoDB driver options.
- Clients use Stable API v1, primary read preference, majority read/write concern, and configured operation timeout.
- URI options pass only through the explicit `allowedConnStringOptions` list.
- Source and target compressor lists are selected independently from config.
- The target client dials with SO_LINGER(0) (`abortOnCloseDialer`): closing a connection discards unsent data and sends RST, so a write a demoted instance buffered during a partition is never retransmitted after it heals. The source client keeps the default dialer.
- `maxPoolSize` survives URI sanitization: omitted means the driver's 100-connection default; explicit zero means unlimited.
- `serverSelectionTimeoutMS` survives URI sanitization and applies per side; omitted means the driver's 30s. Selection also ends at the operation's deadline: its own when it has one (startup ping `PingTimeout`, lease and membership writes `HAOperationTimeout`, HTTP handlers `ServerResponseTimeout`), otherwise the client timeout from `--mongodb-operation-timeout`, so a larger value buys nothing. Zero removes the selection deadline and leaves only the operation's. Behind mongos it covers selecting a mongos, not reaching a shard primary.
- Ping failure triggers a bounded disconnect before returning the connection error.
- `RunWithRetry` retries only transient errors and stops on context cancellation.
- `RetryWithBackoff` supports bounded attempts or context-bounded unlimited retries.
- Version compatibility compares major versions only; source major greater than target is a downgrade error. The returned bool marks lower-to-higher runs; `Support.ClientBulkWrite` gates on major 8+.
- FCV compatibility reads `featureCompatibilityVersion` via `getParameter` (replica sets) or `admin.system.version` (every mongos: it has no FCV of its own), compares `MAJOR.MINOR` numerically, and rejects source FCV higher than target FCV with `FCVDowngradeError`. An in-progress FCV change is `FCVTransitionError` and rejected. A source FCV lower than the target FCV is allowed but `createServer` logs a warning, since the reverse direction would be rejected.
- FCV privileges: `getParameter` on replica sets; `find` on `admin.system.version` behind mongos (`clusterMonitor` alone is not enough). Keep `CONTRIBUTING.md` in sync.
- Integration tests here use testcontainers with `MONGO_VERSION` selecting the image.

## ANTI-PATTERNS

- Do not pass arbitrary MongoDB URI options through the sanitizer.
- Do not use `directConnection` in production connection URIs.
- Do not retry duplicate-key or other classified terminal errors as transient failures.
- Do not continue retry waits after context cancellation.
- Do not add minor/patch compatibility rejection to the major-only binary version contract; the FCV check is the only minor-level gate.
- Do not wrap driver errors when callers intentionally classify them; use a justified `wrapcheck` exception.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

- `struct_field.go` holds how a stored checkpoint is read where the driver's own decoding would alter it: `DecodeStringMap` (a document of strings read element by element, for the namespace mapping and the target database records) and `RepeatedStructField` (resolves a key as the driver's struct decoder does: exact, then lowercase). Neither knows a field: the checkpoint schemas in `pcsm` and `pcsm/catalog` name theirs.
- `ShardingInfo.IsSharded` is false for a `config.collections` entry with `unsplittable: true`: MongoDB 8.0+ tracks an unsharded collection there once `moveCollection` moved it, with key `{_id: 1}`. The clone neither shards it on the target nor holds its mapped name to the sharded limit.
