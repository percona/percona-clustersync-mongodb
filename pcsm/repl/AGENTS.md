# CHANGE REPLICATION KNOWLEDGE

## OVERVIEW

Score 14; distinct change replication domain. Owns change streams, routing, bulk application, barriers, DDL replay, and the resume point.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change repl lifecycle | `repl.go` | Options, start/pause/resume, stream dispatch, checkpoint state |
| Change event decoding | `events.go` | Change-event and pseudo-event representation |
| Change worker ordering | `worker.go` | Hash routing, async bulk queue, writer goroutine, barrier protocol |
| Change bulk execution | `bulk.go` | Client-level and collection-level bulk writers |
| Change DDL replay | `ddl_replay.go` | `PendingDDL`, `TargetNamespace`, `ErrAmbiguousRename` |
| Change generation matching | `generation.go` | `UnknownGenerationError`, source-UUID matching |
| Change scope-crossing renames | `scope_rename.go` | `RenameIntoScopeError` |
| Change claim stamps | `claims.go` | `syncClaimedDatabase` keeps `claimedAt` |
| Test checkpoint safety | `worker_checkpoint_test.go` | Resume point behavior |
| Test async writer behavior | `worker_async_test.go` | Pending bulks and writer completion |
| Test barriers and failures | `worker_test.go` | Drain, release, dead-worker, and error paths |
| Test DDL save ordering | `ddl_replay_test.go` | Pending save before send; an unacknowledged pending save blocks that DDL's send |
| Test live streams | `*_integration_test.go` | Integration-tagged MongoDB cases |

## CONVENTIONS

- `Options` uses zero values as auto/default selectors; `applyDefaults` resolves them once.
- Events for one document route to the same worker by document-key hash to preserve order.
- Each worker builds bulks in its main loop and executes sealed bulks in a separate writer goroutine.
- `lastReplicatedTime` holds the last replicated time and `resumePoint` the resume point. Replay detection keeps strict `<` and applies on every topology: a timestamp resume is inclusive on replica sets too, and a redelivered DDL behind newer committed writes must be dropped, not re-applied.
- `pool.ResumeBound` skips never-routed workers, uses the first routed timestamp for workers with no commit, and otherwise uses their committed timestamp; the resume point advances to the minimum, never backward, and a zero bound is ignored. `pool.ReportingBound` is the same bound over workers with outstanding events only, so a drained worker cannot pin reporting; when all are drained it is the newest commit.
- An execution-owned tracker advances the resume point from `ResumeBound` and the last replicated time from `ReportingBound` every 500ms, independently of dispatcher activity; cleanup stops and joins the tracker before stopping the pool.
- `Route`'s per-worker publishes and the `ResumeBound`, `ReportingBound`, and `Idle` scans are mutually exclusive under `routeMu`, so a scan never skips a worker that a concurrent `Route` is making visible.
- `@tick` carries the server's postBatchResumeToken timestamp from an empty change-stream batch. That the source has no undelivered events before it is inferred from the token's documented resume purpose, not stated by the spec. `run()` applies it to `lastReplicatedTime` only when the worker pool is idle. `appendOplogNote` only stimulates the oplog and is never the tick value.
- A barrier drains routed events, seals pending work, waits for the writer, then waits for explicit resume.
- Worker completion and errors use owned channels; dead workers must remain observable to barrier callers.
- Worker idleness compares event counts, not timestamps: transaction/applyOps events can share one timestamp.
- Bulks are ordered; update documents are bounded (512 KiB, 100 fields) and aggregate size by `config.MaxWriteBatchSizeBytes`; an empty bulk may carry one oversized event.
- Client-level bulk write needs target major 8+ (`mdb.Support.ClientBulkWrite`); `use-collection-bulk-write` forces collection-level bulks.

## ANTI-PATTERNS

- Never advance `resumePoint` from `@tick` events or unread change-stream batches.
- Never release a barrier before every pre-barrier bulk has completed.
- Never block on `barrierReq`, `barrierDone`, or `resumeCh` without also accounting for worker exit or context cancellation.
- Never close a worker queue from more than one owner.
- Never change routing without preserving per-document operation order.
- Never treat a writer error as a successful drain.
- Never count operations after the first ordered-bulk failure as executed.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Collision behavior: [Namespace collisions](../README.md#namespace-collisions).

- A DDL event that sends a command to the target is bracketed by two saves through the injected saver (`SetCheckpointSaver`), with the workers drained (ADR 0003): before the send, `pending` plus the token of the event before it (`lastHandled`); after it, its own token. The saver must acknowledge; nothing is sent otherwise. Its target databases are gated before the first save, so no claim save runs while it is sent; `held` is set during the send and `pcsm` skips checkpoints then. A restored `pending` must be the first event delivered; a replayed rename is judged against its saved `Pre` state (`judgeRename`). `ddlTargetDatabases` decides whether an event sends anything; keep it in step with `applyDDLChange`. It also returns true for an index's TTL change, which sends nothing: the new value must be saved before later writes land, and an unknown source generation must fail it.
- Every shard emits its own event for a DDL on a sharded collection. Copies that share a cluster time share their resume position, the token's `_data` (`mdb.SameResumePosition`), and `startAfter` one skips the others; seen for `createIndexes` and `dropIndexes` on 6.0 to 8.3. `dispatch` passes over a DDL event with the position and namespace of the last handled one (`isShardCopy`): saved as pending, it would sit behind its own token and never be redelivered. Copies at different cluster times are applied again.
- `resumeToken`, when set, is where a migration resumes (`startAfter`); it is retired only once the resume point strictly passes its cluster time. A clean pause saves the last handled event's token. `watchWithRetry` reopens right behind the last queued event, never from the resume point. `ForgetDrained` after a DDL barrier stops idle workers from pinning the resume point. InvalidResumeToken and ChangeStreamFatalError are terminal, except the first InvalidResumeToken right after an invalidate, which reopens with `startAfter`. The watcher reads an event's token before handing it to the dispatcher, which parses DDL into the same header.
- Events are matched to the generation the clone copied by source UUID (`generation.go`); inside the clone window a DDL of a known UUID acts on the catalog's current name (`SourceNamespace` keeps the event's own). After the window an unknown UUID stops a failing resolution after its database gate, unless `adoptMovedGeneration` takes it as a movePrimary's new UUID (8.3 emits no phantom create): sharded source, the catalog holds the event's name under a UUID, and `config.databases` places the database after the clone window. The DML path takes it behind a worker barrier, so no write of the old UUID is still pending.
- Under the failing resolutions a rename into scope fails on the unhandled path (`checkRenameIntoScope`), and one out of scope only drops the migration's copy (`applyRename`). The scope is the resolver's (`sel.Resolver.Scope`); pcsm turns on server temporary collections for the failing resolutions.
- DML of a source database whose target database is not claimed for it calls the catalog gate (`gateDatabases` -> `catalog.UseDatabases`) with its one database in the dispatcher before `Route`, behind a worker barrier unless the resolution checks nothing (`ChecksFirstUse`). Under `failColls` a first write into an unclaimed collection is claimed the same way (`claimCollection`, which saves). A gate or claim error fails the migration before routing, so the resume point never passes the event. `seedDispatcher` seeds `claimedAt`, keyed by source database, once with zero stamps; the catalog's `ClaimedDatabases` and `IsDatabaseClaimed` answer by source database. Gates, failed ones included, and DDL reconcile only affected database names through O(1) catalog membership, including both names of a cross-database rename. Existing stamps stay unchanged, new claims get the event's cluster time, and names no longer claimed lose their stamps.
- A `dropDatabase` event reaches the handler when the filter selects it or its database is claimed. The dispatcher supplies `selected`, `afterClone` (strictly after `cloneFinishTS`) and `stale` (the `claimedAt` stamp is strictly newer than the event). The catalog decides the drop's effect from those facts and its claims. A drop whose target database is claimed for another source database does nothing and replay continues. A stale drop does nothing under every resolution, preserving newer data whose writes below the advanced resume point are never replayed. Repl reads the collision resolution to choose the first-use barrier, the failing-resolution rename and generation rules, and `failColls` claims.
- `catalog.TargetDatabaseError` fails the migration unless its cause is transient (`mdb.IsTransient` sees through it), which the DDL retry loop and the DML gate retry with backoff; a namespace or mapping collision is never retried, and `Unauthorized` is final too. `isNonTransient` decides a collision by type (`catalog.IsCollisionError`) before `mdb.IsTransient`, which reads error types, codes and labels, not message text. It is never mapped to success by the benign-error filter.
- A `shardCollection` first creates the failed indexes that start with the shard key again (`RetryShardKeyIndexes`): the conflict of the one it needs can be gone. `InvalidOptions` is benign for the other DDL events only; for `shardCollection` it would leave the collection unsharded.
- Both bulk writers keep the source namespace of every operation (`clientBulkWrite.sources` at the model's index, `collectionBulkWrite.writes` keyed by it) and resolve the target database once, where the write is addressed: `clientBulkWrite.add` when it builds the model, `collectionBulkWrite.Do` when it opens the collection. The recoverable-update repair re-reads the source by the kept namespace, never by the name a model or target handle carries.
- A namespace the target can't hold under the mapping (`sel.Resolver.CheckTargetNamespace`, an `invalid namespace mapping` error) fails the migration before any target command: DML in `dispatchDML` before the gate, DDL in `applyDDL` after `ddlTargetDatabases` says the event sends a command and before its databases are gated, the pending save and the send. `checkTargetNamespaces` checks every namespace such an event writes or removes, with no condition on `claimedAt` or on a catalog entry: a rename's old name, and its destination unless it leaves the scope under a failing resolution (at the sharded limit when `CollectionSharded` holds the old name as sharded on a sharded target); `shardCollection` at the sharded limit; any other event at its namespace except `dropDatabase`. Events that send nothing are never checked. Each event is checked alone: a collection sharded after the clone's inventory at 236 to 255 target bytes passes its create and fails its `shardCollection`. Under `dropDbs` the gate would otherwise drop an occupied target database for a namespace the migration can never write.
- Then `applyDDL` makes one `gateDatabases` call with all of the event's databases, claimed ones included, and never filters them by `claimedAt`: the catalog classifies them together for a mapping collision before it checks the first, which under `dropDbs` could drop it before the next is found to collide, and checks only the ones it hasn't claimed. A mapping collision fails the migration, unless the context is canceled, with the catalog's text (decided by type, `catalog.MappingCollisionError`); any other gate failure of a DDL event is wrapped with the operation type; a DML gate failure is never wrapped.
