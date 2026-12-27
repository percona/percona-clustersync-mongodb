# CLONE KNOWLEDGE

## OVERVIEW

Score 14; distinct clone domain. Owns sizing, segmentation, parallel reads/inserts, presplitting, and recovery state.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change clone lifecycle | `clone.go` | Options, status, checkpoints, recovery, collection scheduling |
| Change data copy | `copy.go` | Segment reads, batching, insert workers, copied-byte accounting |
| Change shard presplitting | `presplit.go` | Chunk layout and target shard size balancing |
| Change rename serialization | `holds.go` | `nameHolds`: process-local per-source-namespace holds, not claims |
| Test lifecycle/defaults | `clone_test.go` | Unit behavior and option handling |
| Test copy pipeline | `copy_test.go` | Segments, batches, and write paths |
| Test presplitting | `presplit_test.go` | Shard assignment and boundary cases |
| Test live cloning | `clone_integration_test.go` | Integration-tagged MongoDB behavior |
| Test start, renames, vacate | `start_test.go`, `clone_rename_integration_test.go`, `vacate_test.go` | Start checks and moved copies |

## CONVENTIONS

- `Options` zero values mean auto/default: collection parallelism, read workers, insert workers, segment size, and read batch size.
- `Clone` reports immutable status snapshots while internal lifecycle fields remain under `lock`.
- `copiedSize` is atomic because concurrently copied collections report inserted-byte progress through their copy callbacks.
- Clone's `Catalog` interface embeds `catalog.BaseCatalog`; repl defines its own richer interface.
- Checkpoints persist estimated/copied bytes plus start/finish timestamps and errors.
- Recovery is valid only before the clone has been used.
- Target shard size estimates live for one clone and guide presplit placement under a shared mutex.
- `Options.SkipPresplit` skips `presplit` after `ShardCollection` succeeds; the target stays sharded with the source key and keeps the native chunk layout.
- Any hashed shard-key field disables ranged presplitting; equal shard counts mirror sorted source/target pairing.
- Unequal shard counts place largest chunks on the lightest target; failed placement reconciles reservations to last-known owners.
- Collection workers run under an error group so one failure cancels the clone operation.
- Clone takes its start timestamp from `mdb.AdvanceClusterTime`, then calls `mdb.WaitForOpenWrites` before collecting the namespace inventory. Both, and the times of each copy and of the finish, are retried (`mdb.RunRepeatable`). The order matters: a write open at an older cluster time is in neither the inventory nor the change stream. An earlier timestamp replays changes that finished before the start, and a rename into scope among them fails the migration.
- `doCollectionClone` captures the collection's cluster time (`SetCollectionTimestamp`), calls `mdb.WaitForOpenWrites`, then reads the spec and the indexes. The order matters here too: catch-up skips a DDL up to the captured time (`repl/generation.go`), so the copy must include one still open at that moment.
- A non-cancellation presplit error is logged and cloning continues with native chunks.
- `config.Clone*` sizes accept human-readable units; zero means auto (validation in `config/validate.go`).

## ANTI-PATTERNS

- Do not reuse a `Clone` after start or recovery has populated its start timestamp.
- Do not update copied-byte progress through a non-atomic path.
- Do not bypass the namespace filter when enumerating collections.
- Do not add presplit behavior for unsharded targets.
- Do not leave failed presplit reservations as phantom shard load; unknown placement releases the reservation.
- Do not persist worker-local state that cannot be reconstructed from the clone checkpoint.
- Do not assume recovered size estimates were recalculated; current recovery restores checkpoint values.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

- `Start` synchronously captures the anchor and inventory, refuses a namespace the target can't hold under the mapping (`checkTargetNamespaces`), and calls `catalog.PrepareDatabases` over the inventory's sorted distinct databases, then `catalog.CheckCollections` over its names (the `failColls` start check, which claims nothing), without holding the clone lock across I/O. It reserves the start under the lock first, so a concurrent `Start` is rejected before it prepares, and releases the reservation when it returns. A start failure leaves the clone unstarted with no finish time.
- After preparing, `Start` marks the clone started and calls the start saver (`SetStartSaver`, installed by pcsm) outside the clone lock, before the first copy write. A migration restored after a copy write then finds the clone interrupted and never re-clones over its own partial copy, which `failDbs` or `failColls` would meet as occupied. A failed save undoes the start.
- Before copying, every inventory database is claimed, so clone writes never meet the collision gate.
- Each clone task holds its source namespace (`holds.go`) while it writes the target copy. A collection renamed during the clone is resolved again under its new name: a failing resolution drops the copy and clones nothing outside the scope; a name the migration keeps copying is checked against the target's length limit first (`checkTargetNamespaces`), because the inventory check saw only the old name. `vacate` clears a name of a copy that isn't the task's, for a view's task too: a copy with a UUID is never a view's. It settles where the copy's collection is (`settledSourceName`) before it drops or moves the copy, because the task that made it is done and won't copy it again. It checks the name it moves another task's copy to, at the copy's own limit from the catalog (`CollectionSharded`), before it drops or moves anything. `shardCollection` checks the name at the sharded limit again before `catalog.ShardCollection`: its sharding lookup is newer than the one the inventory or the rename check used. A failed cleanup drop fails the clone.
- A task scopes the clone's logger to its name (`nsAttrs`) and scopes it again from the clone's logger after following a rename; the functions it calls, presplit and the segmenter constructors log through the context's logger and add no namespace.
- A collection whose copy met its source drop (`errDroppedDuringCopy`) loses the copy only after `doCollectionClone` returned with every insert batch of it: an insert landing after the drop would recreate it without the catalog entry catch-up matches the source drop by. A source UUID merely gone at the task's lookup is no proof of a drop (movePrimary) and keeps the copy. A drop or a rename can still be rolled back by a source failover, without a change event, and a read under a name the collection lost can find no documents instead of failing: once the copy or the lookup met one, `settledSourceName` looks the collection up until it finds the same before and after `mdb.WaitForOpenWrites`. What is there is copied again, whatever its copy reported. The inventory has no such check. A view is only ever copied as a view: its task has no UUID to follow a collection by that took the name, which is left to the collection's own task or to catch-up. A collection's task never copies a view that took its name either, and looks its collection up instead. After the removal the task still resolves its collection by UUID: the reader opens the name, so the drop it met can be of a replacement, and a surviving collection is copied again.
- The resolver reaches `NewCopyManager` and `presplit`, which resolve the target database where they address the target (`insertBatch`, `replayAndPlace`). The inventory, `sizeMap`, the name holds and the presplit placement ledger stay keyed by source namespace.
