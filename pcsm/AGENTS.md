# PCSM PIPELINE KNOWLEDGE

## OVERVIEW

Score 14; distinct orchestration domain. Owns the state machine and composes catalog, clone, repl, checkpoint, and finalization.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change lifecycle behavior | `pcsm.go`, `start.go`, `finalize_checkpoint.go` | State transitions and checkpoint acknowledgment |
| Change transition saves | `transition.go` | `TransitionSaver`, `ErrCheckpointUnconfirmed` |
| Change persisted settings | `migration_settings.go`, `migration_options.go` | Settings fixed at start; requested tuning, zero stays auto |
| Change persisted pipeline state | `pcsm.go` | `Checkpoint` and `Recover` compose catalog, clone, and repl checkpoints |
| Add a pipeline test double | `mocks_test.go` | Local `Cloner` and `Replicator` substitutes |
| Test state transitions | `state_test.go` | State sequencing and invalid-operation coverage |
| Test finalization status | `finalize_status_test.go` | Started/completed timestamps and unsuccessful indexes |
| Test pause, stop, restore | `pause_lifecycle_test.go`, `stop_test.go`, `recovery_lifecycle_test.go` | Tenure cancellation and restored states |
| Change migration lag monitoring | `pcsm.go` | `monitorInitialSync` uses clone finish time; `monitorMigrationLag` uses source cluster time |
| Work on the clone | `clone/` | Child guidance applies |
| Work on change replication | `repl/` | Child guidance applies |
| Work on target schema state | `catalog/` | Child guidance applies |

## CONVENTIONS

- `PCSM` is the synchronization boundary for lifecycle state; transition checks and mutations stay under `p.lock`.
- `Cloner` and `Replicator` interfaces are the seams used by orchestration tests.
- A fresh `Start` builds one catalog shared by clone and repl.
- `Checkpoint` returns nil while idle and serializes catalog, clone, repl, state, filters, and the current error together under the lifecycle lock. Checkpoints carry no sequence number: the checkpoint writer in the root `recovery.go` orders them by lease term and by writing one at a time.
- Component checkpoint acquisition and BSON marshaling remain one coordinated operation; catalog lock mechanics live in child guidance.
- Recovery reconstructs catalog, clone, and repl before applying component checkpoints.
- `FinalizeStatus` is absent until finalize starts; copy it before returning status to callers.
- `lifecycleCtx` is the deliberate `containedctx` exception for background pipeline ownership.
- Lock order is `lock -> execMu`; `execMu` guards execution handles only.

## ANTI-PATTERNS

- Do not mutate `state`, `err`, component pointers, or finalization status outside the lifecycle lock.
- Do not add a state transition without matching invalid-state coverage.
- Do not restore clone workers from an interrupted migration; their progress is not persisted.
- Do not launch a pipeline execution or finalizer outside `startRun`/`startFinalize`: they derive the execution from the request's tenure context (`WithTenure`) and publish the handle `Stop` cancels and joins.
- Do not treat a component error recorded while the execution was being canceled as a failure: `Stop` settles nothing, and the pipeline it stopped is discarded with its tenure.
- Do not report finalization complete before `CompletedAt` and unsuccessful-index results are available.
- Do not make orchestration tests depend on live MongoDB when the local interfaces cover the seam.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Read [states and status](README.md#states-and-status) before changing `State*`,
and [pause/finalize deadlines](README.md#pausing-change-replication) before changing
request completion. For tenure cancellation and recovery, read [HA](../ha/README.md).

- `Checkpoint` persists a pending `pausing` as `paused`; HTTP status must keep reporting the live drain.
- `Finalize` joins the captured execution outside the lifecycle lock and rechecks it before scheduling catalog work.
- Non-majority target data write concern is stored in the checkpoint and restored into clone/repl options; checkpoints, HA, and DDL stay majority.
- `pauseOnInitialSync` and clone/repl tuning are stored as requested (zero stays auto, never the resolved values) and restored by `Recover`.
- `migrationSettings` (`migration_settings.go`) is what a migration keeps from start to end: write concern, namespace lists, the resolver built from them and the namespace mapping, collision resolution, tuning. `Start` admits it (`newMigrationSettings`), `Recover` decodes it (`checkpoint.settings`), `migrationSettings.checkpoint` writes it and `newComponents` builds catalog, clone and repl from it. A rule only a new migration must pass goes in `newMigrationSettings`, never in decoding: a finalized or failed migration must stay restorable. Both normalize the collision resolution, so every checkpoint stores it (`failDbs` included), and both build the resolver's scope with server temporary collections in scope under the failing resolutions (`scopeOptions`). `TestCheckpointLayoutOfRunSettings` pins the layout. Behavior: [Namespace collisions](README.md#namespace-collisions).
- The mapping's [start checks](README.md#namespace-mapping) are admission-only (`sel.NewResolver`). Restore (`sel.RestoreResolver`) enforces integrity: every source and target is 1 to 63 bytes without NUL, `/`, `\`, `.`, space, `"` or `$`, no target is reserved, no two sources share a target. `*`, the target-only characters `<>:|?` and the selected-source check are never applied on restore. The resolver is the only holder of the mapping, and `nsMapping` is written only by `migrationSettings.checkpoint`. An absent `nsMapping` restores as no mapping; a present one that isn't a document of strings fails the restore (`decodeNSMapping`, on `mdb.DecodeStringMap`).
- `newComponents` installs `saveCheckpoint` as the catalog's claim saver, the clone's start saver and the repl's DDL saver: it asks the tenure's writer (`SetCheckpointSaver`) to capture and save the current checkpoint and waits for the acknowledgment. The writer captures it, so a stale checkpoint never overwrites a newer state such as a persisted pause. The repl dispatcher and `Clone.Start` call it and the writer's capture takes `lock`, so nothing may hold `lock` while waiting on the dispatcher or the clone start. Without a writer it fails (`errNoCheckpointWriter`): callers act only on an acknowledged save. `checkpointLocked` returns no checkpoint while repl reports `CheckpointHeld`, so the periodic writer skips it.
- `runClone` calls `Clone.Start`, which checks target databases and saves the started clone before starting the copy; a start error fails the migration with the clone unstarted, so a new `/start` is admitted. `startRepl` passes the clone's finish timestamp to repl.
- The initial-sync pause happens once: `monitorInitialSync` clears `pauseOnInitialSync` with the pause, under one lock. A restored migration can find the initial sync incomplete again (`@tick` events don't move the resume point), so don't infer "already paused" from the last replicated time.
