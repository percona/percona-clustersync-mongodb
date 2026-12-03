# CHANGE REPLICATION KNOWLEDGE

## OVERVIEW

Score 11; distinct ordered-replay domain. Owns change streams, routing, bulk application, barriers, and the safe resume frontier.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change repl lifecycle | `repl.go` | Options, start/pause/resume, stream dispatch, checkpoint state |
| Change event decoding | `events.go` | Change-event and pseudo-event representation |
| Change worker ordering | `worker.go` | Hash routing, async bulk queue, writer goroutine, barrier protocol |
| Change bulk execution | `bulk.go` | Client-level and collection-level bulk writers |
| Test checkpoint safety | `worker_checkpoint_test.go` | Applied frontier behavior |
| Test async writer behavior | `worker_async_test.go` | Pending bulks and writer completion |
| Test barriers and failures | `worker_test.go` | Drain, release, dead-worker, and error paths |
| Test live streams | `*_integration_test.go` | Integration-tagged MongoDB cases |

## CONVENTIONS

- `Options` uses zero values as auto/default selectors; `applyDefaults` resolves them once.
- Events for one document route to the same worker by document-key hash to preserve order.
- Each worker builds bulks in its main loop and executes sealed bulks in a separate writer goroutine.
- `lastReplicatedOpTime` is the reported frontier; `checkpointOpTime` is the inclusive resume floor, not proof the event at that timestamp was applied. Replay detection keeps strict `<` and applies on every topology: `watchWithRetry` reopens inclusively from the checkpoint on replica sets too, and a redelivered DDL behind newer committed writes must be dropped, not re-applied.
- `pool.Checkpoint` skips never-routed workers, uses the first routed timestamp for workers with no commit, and otherwise uses their committed timestamp; the minimum is the safe floor. `pool.ReportedFrontier` is the same bound over workers with outstanding events only, so a drained worker cannot pin reporting; when all are drained it is the newest commit.
- A run-owned tracker advances the resume floor from `Checkpoint` and the reported frontier from `ReportedFrontier` every 500ms, independently of dispatcher activity; cleanup stops and joins the tracker before stopping the pool.
- `Route`'s per-worker publishes and the `Checkpoint`, `ReportedFrontier`, and `Idle` scans are mutually exclusive under `routeMu`, so a scan never skips a worker that a concurrent `Route` is making visible.
- `@tick` carries the server's postBatchResumeToken timestamp from an empty change-stream batch. That the source has no undelivered events before it is inferred from the token's documented resume purpose, not stated by the spec. `run()` applies it to `lastReplicatedOpTime` only when the worker pool is idle. `appendOplogNote` only stimulates the oplog and is never the tick value.
- A barrier drains routed events, seals pending work, waits for the writer, then waits for explicit resume.
- Worker completion and errors use owned channels; dead workers must remain observable to barrier callers.
- Worker idleness compares event counts, not timestamps: transaction/applyOps events can share one timestamp.
- Bulks are ordered; update documents are bounded (512 KiB, 100 fields) and aggregate size by `config.MaxWriteBatchSizeBytes`; an empty bulk may carry one oversized event.
- Client-level bulk write needs target major 8+ (`mdb.Support.ClientBulkWrite`); `use-collection-bulk-write` forces collection-level bulks.

## ANTI-PATTERNS

- Never advance `checkpointOpTime` from tick events or unread change-stream batches.
- Never release a barrier before every pre-barrier bulk has completed.
- Never block on `barrierReq`, `barrierDone`, or `resumeCh` without also accounting for worker exit or context cancellation.
- Never close a worker queue from more than one owner.
- Never change routing without preserving per-document operation order.
- Never treat a writer error as a successful drain.
- Never count operations after the first ordered-bulk failure as executed.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Collision behavior: [Namespace collisions](../README.md#namespace-collisions).

- DML into an unrecorded database calls the catalog gate in the dispatcher before `Route`, behind a worker barrier under `fail`/`dropDbs`. A gate error fails the run before routing, so the resume position never passes the event. `run` seeds `recordedAt`, keyed by source database, once with zero stamps; the catalog's `RecordedDatabases` and `IsDatabaseRecorded` answer by source database. Successful gates and DDL reconcile only affected database names through O(1) catalog membership, including both names of a cross-database rename. Existing stamps stay unchanged, new records get the event's cluster time, and released names lose their stamps.
- A `dropDatabase` event reaches the handler when the filter selects it or its database is recorded. The dispatcher supplies `selected`, `afterClone` (strictly after `cloneFinishTS`) and `stale` (the `recordedAt` stamp is strictly newer than the event). The catalog decides the drop's effect from those facts and its record. A drop whose target database another source database owns does nothing and replay continues. A stale drop does nothing under every resolution, preserving newer data whose writes below the advanced floor are never replayed. Repl reads the collision resolution only to choose the first-use worker barrier.
- `catalog.TargetDatabaseError` fails the run unless its cause is transient (`mdb.IsTransient` sees through it), which the DDL retry loop and the DML gate retry with backoff; a namespace or mapping collision is never retried, and `Unauthorized` is final too. `isNonTransient` decides a collision by type (`catalog.IsCollisionError`) before `mdb.IsTransient`, which reads error types, codes and labels, not message text. It is never mapped to success by the benign-error filter.
- Both bulk writers keep the source namespace of every operation (`clientBulkWrite.sources` at the model's index, `collectionBulkWrite.writes` keyed by it) and resolve the target database once, where the write is addressed: `clientBulkWrite.add` when it builds the model, `collectionBulkWrite.Do` when it opens the collection. The recoverable-update repair re-reads the source by the kept namespace, never by the name a model or target handle carries.
- A namespace the target can't hold under the mapping (`sel.Resolver.CheckTargetNamespace`) fails the run before any target command: DML before the gate, DDL in `applyDDL` after parsing and before `applyDDLChange`. `checkTargetNamespaces` checks only events that create a target namespace (a create that isn't time-series, an index build with an index other than `_id`, the destination of a rename of a collection the catalog holds, at the sharded limit when `CollectionSharded` says the run sharded it on a sharded target, `shardCollection` on a sharded target), so skipped and benign events stay as they were. Each event is checked alone: a collection sharded after the clone's inventory at 236 to 255 target bytes passes its create and fails its `shardCollection`. The gate is what makes it destructive otherwise: under `dropDbs` it drops an occupied target database before the server refuses the namespace.
