# Pipeline and API reference

Pipeline state and recovery live in [pcsm.go](pcsm.go); HTTP handlers and JSON
responses live in [main.go](../main.go). This reference covers their public
contract.

## States and status

```text
idle --start--> running --pause--> pausing --> paused
                   ^                            |
                   `-----------resume-----------'
                                                |
                                             finalize
                                                v
                                           finalizing --> finalized

running / pausing / finalizing --error--> failed
finalized --start--> running
```

`/finalize` can also accept a running pipeline once initial sync is complete.
It requests a pause and waits for the drain before entering `finalizing`.
See [Pausing replication](#pausing-replication) for request deadlines and retries.

| State | Meaning |
| --- | --- |
| `idle` | Waiting for `/start` |
| `running` | Initial clone or change replication is active |
| `pausing` | Pause accepted; queued writes and monitors are still draining |
| `paused` | Replication has stopped and can resume |
| `finalizing` | Replication has stopped; catalog and index completion is in progress |
| `finalized` | Catalog finalization completed; source writes after replication paused are not included |
| `failed` | An execution failed; inspect logs before recovery |

`/start` begins a new run from `finalized`. Resume eligible replication-phase
failures explicitly with `{"fromFailure":true}` or `pcsm resume --from-failure`.
An interrupted clone requires a new `/start` to re-clone. Wait for
`initialSync.completed`, not just `cloneCompleted`, before finalizing.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/status` | GET | Pipeline status |
| `/start` | POST | Start with optional namespace filters, collision resolution, clone/repl tuning, and write concern |
| `/pause` | POST | Accept a pause of running change replication, not an in-flight clone |
| `/resume` | POST | Resume paused replication or eligible explicit failure recovery |
| `/finalize` | POST | Wait for replication to stop, then schedule catalog finalization |
| `/metrics` | GET | Prometheus scrape surface |
| `/debug/pprof/*` | Handler-specific | Go profiling and debugging |

The [`startRequest`](../main.go) type defines the `/start` body.
HA role checks and the optional response envelope are documented in
[API on STANDBY](../ha/README.md#api-on-standby).

| Status field | Type | Meaning |
| --- | --- | --- |
| `ok` | bool | No pipeline error is reported |
| `error` | string | Error text, omitted when empty |
| `state` | string | Current pipeline state |
| `info` | string | Human-readable detail, omitted when empty |
| `nsCollisionResolution` | string | The run's [collision resolution](#namespace-collisions), present when a run exists |
| `pauseOnInitialSync` | bool | Automatic pause on initial sync is still pending, omitted once accepted or when not requested |
| `lagTimeSeconds` | int64 | Logical source-to-target lag |
| `eventsRead` | int64 | Change-stream events read, excluding tick events |
| `eventsApplied` | int64 | Events applied to target |
| `lastReplicatedOpTime.ts` | string | Reported frontier timestamp; ticks can advance it without a real apply |
| `lastReplicatedOpTime.isoDate` | string | Reported frontier time in RFC3339 |
| `initialSync.completed` | bool | Clone and catch-up completed |
| `initialSync.cloneCompleted` | bool | Bulk clone completed |
| `initialSync.lagTimeSeconds` | int64 | Initial-sync logical lag, omitted when zero |
| `initialSync.estimatedCloneSizeBytes` | uint64 | Estimated clone size, omitted when zero |
| `initialSync.clonedSizeBytes` | uint64 | Bytes cloned |
| `finalization.completed` | bool | Finalization completed successfully |
| `finalization.startedAt` | time | Finalization start, when available |
| `finalization.completedAt` | time | Finalization completion, when available |
| `finalization.unsuccessfulIndexes[]` | array | Reports with `namespace`, `indexName`, `type` (`failed`, `incomplete`, `inconsistent`), optional `keys`, and `reason` |

Idle status omits initial-sync, optime, and finalization objects while numeric
counters remain zero. Optime is absent until a frontier is available.
Finalization is absent until requested; empty index reports are omitted.
Recovered finalized state retains completion, but not finalization timestamps
or unsuccessful-index reports.

## Starting replication

`POST /start` and `pcsm start` launch the run and return success only after
the first checkpoint, including the requested namespace filter and run options,
is acknowledged. If the checkpoint was not written, the previous checkpoint
is unchanged and the new run does not launch.

The HTTP request waits up to five seconds, including time spent waiting for
the ACTIVE tenure to finish restoring. A timeout or disconnect does not cancel
a checkpoint write already in progress. If the result could not be confirmed,
or the start was saved but could not launch on that instance, check `/status`
on ACTIVE before retrying. The old state can remain visible while a save is
pending; a retry cannot overtake it.

The run saves another checkpoint once the clone has started, before the clone
copies anything to the target. If recovery finds only the first checkpoint,
nothing was copied, and it starts the clone again with the saved options. If a
later checkpoint records an interrupted clone, the run restores as `failed`
and requires a new `/start`.

A run into target databases that already hold data fails by default. See
[Namespace collisions](#namespace-collisions).

## Namespace collisions

A namespace collision is a run about to write to an occupied target database:
an in-scope target database that the target lists and that the run has no
record of creating. Any collection or view counts, an empty one included, and so
do `system.views` and `system.profile`. A sharded target database with only a
`config.databases` entry isn't listed, so it isn't occupied.

The collision resolution is set with `pcsm start --ns-collision-resolution` or
`{"nsCollisionResolution":"dropDbs"}` in the `/start` body. It's stored with
the run, applies for the whole run, survives failover, and is reported by
`/status`. An omitted value means `fail`; an unknown value rejects the start.

| Value | On a namespace collision |
| --- | --- |
| `fail` (default) | The run enters `failed` before writing to that database. The error names every occupied database found |
| `dropDbs` | PCSM drops the occupied database with `dropDatabase`, logs its name, and continues |
| `dropColls` | Nothing is checked. Each collection is dropped right before it's copied or recreated, which was the behavior before `fail` became the default |

A run checks a target database at the start, for every database the clone
copies into, and later at its first use for any other database. With `fail`,
`/start` still answers ok; read the collision from `/status`. `admin`, `config`,
`local` and `percona_clustersync_mongodb` are never dropped; occupying one is a
collision under `dropDbs` too. Under `dropColls`, a source `dropDatabase` the
namespace filter selects drops every collection and view in the target
database, and a source rename can overwrite a target collection outside the
filter.

### Source `dropDatabase` and release

A redelivered source `dropDatabase` older than the database's current use is
skipped under every collision resolution.

With `fail` and `dropDbs`, a source `dropDatabase` after the clone window is
sent to the target as a real `dropDatabase` for a target database the run uses,
also when the namespace filter selects only some of its collections. That
release frees the name for later use by the run. On a sharded target the real
drop also removes the database's primary shard assignment, `system.views`,
`system.profile`, and the zone ranges under it.

Inside the clone window, a source `dropDatabase` is handled as with
`dropColls`: per-collection drops when the filter selects it, nothing when it
hides it. The database isn't released. Only a `dropDatabase` the change stream
delivers can be a release.

### Privileges

The target user's built-in roles are listed in
[Configure authentication](https://docs.percona.com/percona-clustersync-for-mongodb/install/authentication.html):
`restore`, `clusterMonitor`, `clusterManager` and `readWriteAnyDatabase`.

- `listDatabases`: `fail` and `dropDbs` list the target's databases with
  `authorizedDatabases: false`, so a missing privilege fails the run instead of
  hiding a database. The built-in roles grant it.
- `dropDatabase` on application databases: none of the built-in roles grant it. `fail`
  and `dropDbs` need it from the first `dropDatabase` the run sends to the
  target. Without it the run fails with `Unauthorized`. Grant it to the target
  user through a custom role:

  ```javascript
  db.getSiblingDB("admin").createRole({
    role: "pcsmDropDatabase",
    privileges: [{ resource: { db: "", collection: "" }, actions: ["dropDatabase"] }],
    roles: [],
  });
  db.getSiblingDB("admin").grantRolesToUser("target", ["pcsmDropDatabase"]);
  ```

- `dropColls` needs no new privilege.

### Recovery

| Failure | Operator action |
| --- | --- |
| Collision at the start, before the clone | Clean up the target or pick another resolution, then a new `/start` |
| Collision during replication | Drop the occupied target database, then `pcsm resume --from-failure`; the failed event is replayed |
| `Unauthorized` on `dropDatabase` | Grant the action, then a new `/start` (start check) or `pcsm resume --from-failure` (replication) |

### Operating condition

Keep other writers out of in-scope target databases for the whole run,
released ones included. A run checks only its own record. It doesn't detect
another writer or coordinate with other runs on the same target, and no
checkpoint makes reuse of a released name by someone else safe.

With `fail` and `dropDbs`, a run saves a checkpoint holding the record of a
target database before its first write into it during replication, so a run
restored after a crash, a restart or a failover knows the databases it created
as its own. Each new database's first use waits for a full run checkpoint;
the cost grows with the catalog size and matters when many databases are
created during replication. An interrupted initial clone isn't resumable: a
new `/start` meets the databases the earlier attempt copied into as occupied.
With `fail`, clean them up or start with `dropDbs`.

## Pausing replication

`POST /pause` and `pcsm pause` acknowledge the pause request immediately.
Status changes from `running` to `pausing` while queued writes drain, then to
`paused` once replication has stopped. A drain failure changes status to
`failed` instead.

Wait for `state: "paused"` before treating the pause as complete. A resume
request received during `pausing` waits for completion within its request
deadline; a timeout stops that wait, not the accepted pause. State-aware clients
must recognize `pausing`, including when `pauseOnInitialSync` is enabled.
A start request during `pausing` is rejected immediately as already running.

`POST /finalize` also waits for replication and monitor cleanup, with a
five-second HTTP request deadline. If that wait expires, the pause continues,
but no catalog finalization is scheduled. Wait for `paused` and retry
`/finalize`, or inspect the error if the state becomes `failed`. Once
`/finalize` succeeds, catalog finalization proceeds asynchronously. Wait for
`state: "finalized"` before treating finalization as complete: PCSM reports
it only once the checkpoint is acknowledged. If finalization is interrupted
before that checkpoint is saved, the next ACTIVE can restore an earlier state,
including `running`.

## Target data write concern

Clone inserts and replication data writes default to `majority`. To change their
acknowledgment requirement for a run, pass `--target-write-concern=1` to
`pcsm start` (or set `PCSM_TARGET_WRITE_CONCERN=1` for it), or send
`{"targetWriteConcern":"1"}` to `/start`. Values are `majority` or a positive
integer. Unacknowledged writes (`0`) are not supported. The server has no write
concern setting, so a run started without one uses `majority`. The value is
stored with the run and retained during checkpoint recovery and HA takeover.
Start a new run to change it. Checkpoints, HA state, and catalog DDL always use
majority write concern.

Using `1` can reduce stalls when target secondaries lag, but acknowledgment from
the primary alone does not make data majority-durable. A target primary failure
can roll back acknowledged data, and a majority checkpoint does not guarantee
that earlier data writes on other shards are durable. Keep `majority` when
automatic recovery must preserve that guarantee. Lower it only for a controlled
migration that can tolerate restarting and validating the copy after a target
failure. Retain the source and verify target consistency before cutover.

If a numeric write concern is unsatisfiable while a majority remains available
(for example, `w:3` with one of three target nodes down), HA and checkpoint
writes can still succeed. Replication bulk writes retry transient errors until
their execution context is canceled or an unrecoverable error occurs, so the
pipeline can remain `running`. Clone inserts make at most three attempts,
with 5s and 10s backoffs between attempts, and fail the run. Each attempt is
subject to the MongoDB operation timeout and can end earlier.
