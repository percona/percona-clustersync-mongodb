# TARGET CATALOG KNOWLEDGE

## OVERVIEW

Score 14; distinct target-schema domain. Owns collection/index metadata, DDL, checkpoint locking, claims, collision admission, and index finalization.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change collection metadata | `catalog.go` | Namespaces, UUID map, create/drop/modify operations |
| Change index policy | `index.go` | Unsuccessful-index classification and finalize recovery |
| Change collision resolutions | `collision.go`, `admission.go` | `CollisionResolution`; one `collisionPolicy` per resolution |
| Change database claims | `claims.go` | `databasePair`, `targetClaims`; reads no MongoDB |
| Change failColls claims | `collection_unit.go` | `CollectionClaim`, guarded `*Owned` commands |
| Change source drop handling | `source_drop.go` | `ApplySourceDropDatabase` |
| Change target I/O port | `target.go` | `targetPort`, `mongoTarget`; target names only |
| Test catalog state | `catalog_test.go` | Collection and checkpoint behavior |
| Test UUID handling | `catalog_uuid_test.go` | UUID-to-namespace mapping |
| Test index modification | `modify_index_test.go` | `collMod` and index changes |
| Test live index behavior | `index_integration_test.go` | Integration-tagged source/target cases |
| Test collisions and mapping | `collision*_test.go`, `mapping_collision_integration_test.go`, `mapped_fail_colls_*_test.go` | Resolutions, mapping collisions |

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
- Never treat source probes and target recreation as atomic; source DDL is not blocked during finalize.
- Never create timeseries support by passing bucket namespaces through existing collection logic.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Collision behavior: [Namespace collisions](../README.md#namespace-collisions).

- The target-database claims (`targetDBs`, target -> source database) are separate from `Databases` on purpose: `Databases` loses a database with its last collection and never holds views, the claims must survive both. It's checkpointed as `targetDatabases` and read back with `mdb.DecodeStringMap`, as written or not at all.
- Claims are decided by pair (`databasePair`: a source database and the target database it resolves to) in `targetClaims` (`claims.go`), which reads no MongoDB: no claim, same source, or other source. Other source is a mapping collision (`MappingCollisionError`), returned before any target command under every resolution. `admitDatabases` (under `admit`) and `PrepareDatabases` classify all pairs of one operation together, before the policy is asked.
- `UseDatabases` is change replication's only first-use entry point: every source database of one event in one call, on `admitDatabases`. A mapping collision among them or with the claims is returned before anything is listed, dropped, claimed or saved for any; then each is admitted in order, a claimed one needing nothing. Joint classification, not transactional acquisition: a later database can fail after an earlier one was claimed and saved. Under `failColls` it only checks and updates the in-memory database claims, under `dropColls` it only claims; neither lists nor saves.
- Entry points change replication and the clone call for one collection log through `log.Ctx(ctx)` and add neither `ns` nor `targetNs`: the caller scoped the logger. `nsLogger` and `withTargetNS` serve finalize, which starts with a bare logger and sets both.
- Entry points take source databases and source namespaces, and `Databases` and the UUID map stay keyed by source. `targetDatabase` is the only resolution (`pair`, `targetNS`); a name it returned is never passed to it again. A resolved namespace is a `targetNamespace`: production code constructs it through `targetNS` (`Catalog`, `databasePair`) and never turns it back into a `Namespace`, by convention. The compiler checks only where the type is required: the namespace arguments of `targetPort`, `claimKey` and `collectionCollision` take no `Namespace`, and `Catalog.targetNS` takes no `targetNamespace`. Untyped: database arguments (resolved target names passed as strings, admitted or not: `listCollections`, `listDatabases`, `dropDatabase`), the handles `runAdmitted` supplies from admitted pairs, record-key prefix scans, formatting verbs. A claim is still looked up by source namespace, owner first. `targetHandle` is the only place an application database handle is built from `c.target`: lint (`forbidigo`) forbids `c.target.Database` elsewhere in the package, except the literal `admin` with a `nolint` reason. `mongoTarget` builds its own handles from the names it is passed (`t.client.Database(ns.db)`). `targetPort` takes target names only.
- Catalog target commands name the source namespaces they act on. Outside `failColls` they go through `runAdmitted`, which admits each with the migration's `collisionPolicy` (`admission.go`: one implementation per resolution, every case; an unknown value admits nothing) before retrying the send, and hands the closure the admitted target handles, in the order of the namespaces. A closure never names a target database itself. Under `failColls` the `*Owned` methods (`createOwned`, `requireOwned`, `dropOwned`, `renameOwned`) call `admit` directly and send through `targetPort`; a collMod (`runModify`) goes on through `send` with a target handle, and `CreateIndexes` and `ShardCollection` still go through `runAdmitted`, after claiming the collection (`ClaimCollection`, unsaved). A policy takes pairs and never decides a mapping collision. Branches that send nothing do not admit. Admission reads and drops through `targetPort` (`target.go`), whose listings are complete or fail; tests use the in-memory `memoryTarget`. Direct `mdb.RunWithRetry` calls are forbidden by lint except for the admitted send path, the port, legacy per-collection database drops, and finalize. Each exception carries a `nolint:forbidigo` reason. Data writes outside the catalog retain their call-chain gates.
- Under `failColls` the command methods branch to `collection_unit.go`, which takes source namespaces and keeps its claims (`targetColls`, checkpointed as `targetCollections`) and reads and writes the target under the target namespace: claims are made only after the migration's own create, from the UUID read back; destructive commands carry the claim's UUID or compare the claim's view definition; a mismatch is a collision unless a listing shows a drop already took effect. `createOwned` never saves: a DDL event's own checkpoint holds the claim, and only `ClaimCollection(..., save=true)`, from change replication's first write, saves. A failed save removes the claim.
- Every `createIndexes` sends its specification through `databasePair.targetIndexSpec`, finalize's included: it spells out the simple collation, which the source lists as none, except for version 1 indexes. The catalog keeps the specification as the source returned it.
- `unique`, `prepareUnique`, `hidden` and `expireAfterSeconds` are never on the target before finalize (`deferIndexOptions`, `ModifyIndex`). A placeholder TTL isn't harmless: the highest one still deletes documents dated before 1958.
- `Finalize` collects its targets under the read lock and acts after releasing it; a `*TargetDatabaseError` is its fatal error, never an index outcome.
- `CheckCollections`, `ReconcileRename`, `Finalize` and `TargetNamespaceStates` don't check for a mapping collision: they rely on their caller's admission. The clone prepares its databases before it checks collections; change replication gates a database before it reconciles or reads it, except the destination of a rename out of scope under a failing resolution, which the pending save reads without gating it on its own and nothing writes.
- Gate and disownment I/O (`listDatabases`, `dropDatabase`) run outside the catalog lock; the claim is committed under the lock before the gate returns. `ApplySourceDropDatabase` decides disownment from the event facts and an O(1) claim lookup; a drop whose target database is claimed for another source database, and a stale drop, do nothing under every resolution. Its private disownment removes the `Databases` entry and claim together: under `failDbs`/`dropDbs` only after `dropDatabase` succeeded, under `failColls` only after every guarded drop of the migration's own names succeeded (with the notes of unread creates in that target database), under `dropColls` on the catalog's entries alone.
- `dropDatabase` is sent as a command, not `Database.Drop`, which hides `NamespaceNotFound`.
- Under `failDbs`/`dropDbs`, `UseDatabases` calls the claim saver (`SetClaimSaver`, installed by pcsm) after claiming a new database, before it checks the next one or returns, outside the catalog lock, so the first write follows a checkpoint holding the claim. A failed save removes the claim again. `PrepareDatabases` saves nothing: the clone's start save, before its first copy write, holds the claims.
- Every gate and disownment error is a `*TargetDatabaseError`.
- `PrepareDatabases` clears all claims first: claims restored from an earlier preparation belong to an older source anchor.
- A `failColls` claim holds exactly one guard: a 16-byte UUID of the UUID binary subtype or a view definition with a `viewOn` (`CollectionClaim.identified`). `Recover` refuses a `targetCollections` entry without one, or whose key isn't `db.coll`, and installs nothing then. `claimCreated` returns a collision for a listing without one, so no checkpoint the migration writes is refused.
- `Recover` installs nothing from a checkpoint that contradicts the resolver (`checkClaims`): a claim whose source database doesn't resolve to its target database, or, in a migration with a mapping, an entry holding collections whose target database isn't claimed for it.
