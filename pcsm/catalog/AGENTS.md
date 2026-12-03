# TARGET CATALOG KNOWLEDGE

## OVERVIEW

Score 11; distinct target-schema domain. Owns collection/index metadata, DDL, checkpoint locking, and index finalization.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change collection metadata | `catalog.go` | Namespaces, UUID map, create/drop/modify operations |
| Change index policy | `index.go` | Unsuccessful-index classification and finalize recovery |
| Test catalog state | `catalog_test.go` | Collection and checkpoint behavior |
| Test UUID handling | `catalog_uuid_test.go` | UUID-to-namespace mapping |
| Test index modification | `modify_index_test.go` | `collMod` and index changes |
| Test live index behavior | `index_integration_test.go` | Integration-tagged source/target cases |

## CONVENTIONS

- `BaseCatalog` is the shared interface consumed by clone and repl.
- `Catalog.Databases` is guarded by one `sync.RWMutex`.
- `LockWrite` deliberately takes the read lock: it freezes writers while checkpoint BSON reads the maps.
- `Checkpoint` assumes its caller already holds `LockWrite`; it must not recursively call `RLock`. Keep that lock until the returned maps are no longer being read, including BSON marshaling.
- MongoDB I/O occurs outside the catalog write lock; successful results are committed to memory under a short lock.
- Index outcomes are classified as `failed`, `incomplete`, or `inconsistent`.
- Finalization rechecks current source index state before recreating incomplete or inconsistent indexes.
- Timeseries collections are explicitly unsupported.

## ANTI-PATTERNS

- Never add another `RLock` inside `Checkpoint`; recursive read locking can deadlock when a writer is pending.
- Never hold the catalog write lock across MongoDB network I/O.
- Never mutate `Databases`, collection entries, UUIDs, or index entries without the catalog lock.
- Never collapse unsuccessful-index categories; API status exposes their distinct meanings.
- Never treat source probes and target recreation as atomic; source DDL is not fenced during finalize.
- Never create timeseries support by passing bucket namespaces through existing collection logic.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Collision behavior: [Namespace collisions](../README.md#namespace-collisions).

- The target-database record (`targetDBs`, target -> source database) is separate from `Databases` on purpose: `Databases` loses a database with its last collection and never holds views, the record must survive both. It's checkpointed as `targetDatabases`.
- Ownership is decided by pair (`databasePair`: a source database and the target database it resolves to) in `targetOwners` (`ownership.go`), which reads no MongoDB: no owner, same source, or other source. Other source is a mapping collision (`MappingCollisionError`), returned before any target command under every resolution. `acquire` and `PrepareDatabases` classify all pairs of one operation together.
- Entry points take source databases, and `Databases` and the UUID map stay keyed by source. `targetDatabase` is the only resolution; a name it returned is never passed to it again. `targetHandle` is the only place a target database handle is built: lint (`forbidigo`) forbids `c.target.Database` elsewhere in the package, except the literal `admin` with a `nolint` reason.
- Catalog target commands use `runWithDatabase`, which gates every application database named by the command once before retrying the send and hands the closure the acquired target handles, in the order of its source databases. A closure never names a target database itself. Branches that send nothing do not gate. Direct `mdb.RunWithRetry` calls are forbidden by lint except for the gated helper, gate I/O, legacy per-collection database drops, and finalize. Each exception carries a `nolint:forbidigo` reason. Data writes outside the catalog retain their call-chain gates.
- Gate and release I/O (`listDatabases`, `dropDatabase`) run outside the catalog lock; the record is committed under the lock before the gate returns. `ApplySourceDropDatabase` decides release from the event facts and an O(1) record lookup; a drop whose target database is recorded for another source database, and a stale drop, do nothing under every resolution. Its private release removes the `Databases` entry and record together, only after `dropDatabase` succeeded.
- `dropDatabase` is sent as a command, not `Database.Drop`, which hides `NamespaceNotFound`.
- Under `fail`/`dropDbs`, `UseDatabase` calls the record saver (`SetRecordSaver`, installed by pcsm) after recording a new database and before returning, outside the catalog lock, so the first write follows a checkpoint holding the record. A failed save removes the record again. `PrepareDatabases` saves nothing: the clone's start save, before its first copy write, holds the records.
- Every gate and release error is a `*TargetDatabaseError`.
- `PrepareDatabases` clears all records first: records restored from an earlier preparation belong to an older source anchor.
- `Recover` installs nothing from a checkpoint that contradicts the resolver (`checkOwners`): a record whose source database doesn't resolve to its target database, or, in a run with a mapping, an entry holding collections whose target database isn't recorded for it.
