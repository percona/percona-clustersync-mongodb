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
| `/start` | POST | Start with optional namespace filters, namespace mapping, collision resolution, clone/repl tuning, and write concern |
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
| `namespaceMapping` | object | The run's [namespace mapping](#namespace-mapping), source database to target database, omitted when the run has none |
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
| `finalization.unsuccessfulIndexes[]` | array | Reports with `namespace`, optional [`targetNamespace`](#namespace-mapping), `indexName`, `type` (`failed`, `incomplete`, `inconsistent`), optional `keys`, and `reason` |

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

A namespace collision is a run about to write to a target namespace another
writer occupies. What counts as occupied depends on the collision resolution's
collision unit:

- An occupied target database is an in-scope target database the target lists
  and the run has no record of creating. Any collection or view counts, an empty
  one included, and so do `system.views` and `system.profile`. A sharded target
  database with only a `config.databases` entry isn't listed, so it isn't
  occupied.
- An occupied target collection is a collection or view the target lists under
  the exact name the run is about to create or write, and that the run has no
  record of creating. An empty one counts. Other collections in the database
  never make a name occupied, and a database holding only `system.views` holds
  no occupied name.

The collision resolution is set with `pcsm start --ns-collision-resolution` or
`{"nsCollisionResolution":"failColls"}` in the `/start` body. It's stored with
the run, applies for the whole run, survives failover, and is reported by
`/status`. An omitted value means `failDbs`; an unknown value rejects the start.

| Value | Collision unit | On a namespace collision |
| --- | --- | --- |
| `failDbs` (default) | Database | The run enters `failed` before writing to that database. The error names every occupied database found |
| `failColls` | Collection | The run enters `failed` before writing to that collection or view. The error names every occupied namespace found |
| `dropDbs` | Database | PCSM drops the occupied database with `dropDatabase`, logs its name, and continues |
| `dropColls` | Collection | Nothing is checked. Each collection is dropped right before it's copied or recreated, the behavior before collision checks existed |

With `failDbs` and `failColls`, `/start` still answers ok; read the collision
from `/status`. `admin`, `config`, `local` and `percona_clustersync_mongodb` are
never dropped; occupying one is a collision under `dropDbs` too.

### `failDbs`

A run checks a target database at the start, for every database the clone
copies into, and at its first use for any other database, and records it when
it checks it. A recorded database lets the run create, drop and overwrite
anything in it without another check: a collection another writer adds to a
database the run uses is no collision and isn't protected (see
[Operating condition](#operating-condition)). A rename replaces its destination
only in a database the run already uses; anywhere else an existing destination
is a collision.

### `failColls`

The run owns only the collections and views it creates, never a database. The
clone's start check lists every name the clone is about to copy, and one error
names every occupied one before any copy write. During replication a name is
checked at its first use: a create event, the first write into a name with no
create seen, an index build, sharding, or a rename onto it.

A collection is recorded around the run's own create, with the target UUID read
right after it; a view with its definition as the server normalized it. The
start check records nothing: a name absent then can be taken before the clone
reaches it. Within a run's own collection, writes, index builds, `collMod` and
sharding go by name; destructive commands are guarded by the server:

| Command on a recorded name | Guard |
| --- | --- |
| `drop`, `dropIndexes` | The recorded UUID (`collectionUUID`) |
| Rename within a database | The old name's UUID and, onto a recorded name, its UUID (`dropTarget: <UUID>`) |
| Rename across databases | None accepted by the server: feasibility is checked first, then the run's own destination is dropped by its guard and the rename replaces nothing |
| View drop or `collMod` | The recorded definition, compared on a fresh listing |

A guard mismatch is a collision, unless a listing shows that a drop already
took effect. A `drop`, `collMod` or `dropIndexes` of a name the run didn't
create needs that name absent, and does nothing then. No `dropDatabase` is
ever sent, and no new privilege is needed.

Each collection created during replication, server temporary ones such as
those of `$out` included, waits for a full run checkpoint before its first
write.

### `dropDbs` and `dropColls`

`dropDbs` drops an occupied target database whenever the run first needs it,
also long after the start. Under `dropColls` a source `dropDatabase` the
namespace filter selects drops every collection and view in the target
database, and a source rename can overwrite a target collection outside the
filter.

### Scope-crossing renames

| Rename | `failDbs`, `failColls` | `dropDbs`, `dropColls` |
| --- | --- | --- |
| Out of scope: the old name is selected, the new one isn't | The run drops its own copy under the old name, logs a warning and writes nothing at the destination | Applied |
| Into scope: the old name isn't selected, the new one is | The run enters `failed`, also inside the clone window | Skipped |

A rename into scope stops the run because documents written before it were
never copied, and nothing records which collection the clone copied; it stops
even when the clone happened to copy the renamed documents. A resume replays the
same rename and fails again, so recovery is a new run (see
[Recovery](#recovery)). A collection the clone is copying when it is renamed out
of scope is dropped and not cloned.

Under `failDbs` and `failColls` a server temporary collection, which the source
server creates under a generated name and renames into place (`$out`,
`convertToCapped`, a rename across databases), is in scope whenever its
database has a selected collection. `$out` into a selected collection under an
exact include therefore reaches the target. An explicit exclusion of the name
still wins. `dropDbs` and `dropColls` select temporary collections by name, as
before.

### Replay after a restore

Every DDL event that sends a command to the target is saved twice with the
workers drained: before it is sent, with the resume token of the event before
it and the target state it acts on, and after it, with its own token. A restore
resumes right before the pending event and replays only it, after checking
whether the target already reflects it; a partial rename or one whose names are
both gone stops the run. Replication resumes from a saved token with
`startAfter`, and from the resume timestamp once every event up to the token's
cluster time is applied.

Each such event waits for two full run checkpoints, whose cost grows with the
catalog: workloads heavy in DDL, such as frequent `$out`, index builds or
collection creation, and the catch-up after a DDL-heavy clone window, replicate
more slowly. Before this, a restore could replay an insert into a collection
renamed after the last checkpoint and replace the complete destination with it,
silently, under every collision resolution.

During the catch-up after the clone, an event is matched to the collection the
clone copied by its source UUID: a create the clone already copied is skipped,
an event of a collection gone before the clone's inventory is skipped, and a
rename the clone already reflects renames nothing. Views, which have no UUID,
replay by name. After the clone window an event of a collection whose source
UUID the run never saw stops the run under `failDbs` and `failColls`, with one
exception: `movePrimary` gives each moved unsharded collection a new UUID, and
MongoDB 8.3 emits no event for it. On a sharded source whose database was last
placed on a primary shard after the clone window, the run takes the new UUID
for the collection it holds under the event's name.

Known limitation: a rename skipped because the clone copied a newer collection
at its destination leaves the renamed collection's copy under its old name.
Later renames during the clone window that reuse that name can overwrite the
copy, and a collection replaced by a rename with `dropTarget` stays on the
target, under every collision resolution.

Known limitation: the placement check sees only the database's last
`movePrimary`. After one move inside the clone window and another after it, a
drop or rename the window skipped goes unnoticed, and later writes can reach
the wrong target collection. On MongoDB 8.3 a drop that is the first event of
a moved collection isn't replicated: the target keeps the collection, under
every collision resolution.

### Source `dropDatabase` and release

A redelivered source `dropDatabase` older than the database's current use is
skipped under every collision resolution.

| Resolution | Source `dropDatabase` after the clone window | Inside the clone window |
| --- | --- | --- |
| `failDbs`, `dropDbs` | A real `dropDatabase` of a target database the run uses, also when the filter selects only some of its collections; releases it | Per-collection drops when the filter selects it, nothing when it hides it; no release |
| `failColls` | Guarded drops of the run's own collections and views in it; releases them | The same drops when the filter selects it, nothing when it hides it; no release |
| `dropColls` | Per-collection drops when the filter selects it | The same |

A release frees the name for later use by the run. On a sharded target a real
`dropDatabase` also removes the database's primary shard assignment,
`system.views`, `system.profile`, and the zone ranges under it. Only a
`dropDatabase` the change stream delivers can be a release.

### Namespace mapping

A namespace mapping replicates a source database under another target database
name. Collection names don't change. It's set with
`pcsm start --namespace-mapping src=dst`, repeated or comma-separated, or
`{"namespaceMapping":{"src":"dst"}}` in the `/start` body. Only the body can
map a name holding `,` or `=`. It's stored with the run, applies for the whole
run, and survives failover.

The namespace filter matches source names, and an unmapped database keeps its
name. An entry that maps a database to itself changes nothing. A repeated
source keeps its last target. In the body, an omitted field or `{}` means no
mapping; `null`, a value that isn't an object, and an entry whose value isn't a
string are refused with HTTP 400 and the reason in the body. `pcsm start`
refuses an empty value, an entry that isn't `src=dst`, and any argument that
isn't a flag: in `--namespace-mapping a=b c=d`, `c=d` is refused, not mapped.

The start is refused at the first check an entry fails, in this order:

| Start check | Rule |
| --- | --- |
| Source name | 1 to 63 bytes, without NUL, `/`, `\`, `.`, space, `"`, `$` or `*` |
| Target name | The source name rule, and without `<`, `>`, `:`, `\|` or `?` |
| Reserved target | Not `admin`, `config`, `local` or `percona_clustersync_mongodb`, ASCII case ignored |
| Duplicate target | No two sources have the same target, ASCII case ignored |
| Selected source | The namespace filter selects at least part of the source database |

`/start` doesn't refuse a mapping because its target could also be selected as
a source database. While a run is in progress, target names are compared
exactly: names that differ only by case are left to the target server. A source
rename is judged by its source names, as [without a mapping](#scope-crossing-renames),
and each end it writes is addressed in the target database of its own source
database.

A longer target name makes a namespace longer on the target than on the source.
Whether it fits depends on the collection name too, so the start checks can't
refuse it. A namespace past MongoDB's limit on the target, 255 bytes or 235
for a collection sharded on a sharded target, makes the mapping invalid. The
run fails before sending the command for which the namespace is too long, with
`invalid namespace mapping: target namespace "<target>" of source namespace "<source>" is <n> bytes long, the limit is <limit>`:

- in the clone's inventory, before the clone prepares any target database. As
  with a mapping collision at the start, `/start` answers ok; read the failure
  from `/status`. A collection the source renames during the clone is checked
  under its new name before the clone copies it again. Under `failDbs` and
  `failColls` the target copy of one renamed out of scope, if there is one, is
  dropped, and its new name isn't checked. A copy the clone moves to the name
  its collection has now is checked under that name first.
  A collection the source shards after its name was checked is held to the
  sharded limit right before the clone shards it on the target.
- during replication, at the first event that writes or sends a command naming
  it, before its target database is checked and before the event is routed,
  saved or sent, also in a database the run already uses: a document write, a
  create, an index build, a `collMod`, a `drop`, a `dropIndexes`, a
  `shardCollection` (at the sharded limit), and a rename at both its names. A rename's new name takes the sharded
  limit when the run sharded the collection on a sharded target. The new name
  of a rename out of scope under `failDbs` and `failColls` isn't checked: the
  run only drops its copy under the old name. An event that sends nothing, such
  as a time-series create, isn't checked.

Each event is checked on its own. A collection the source shards after the
clone's inventory, 236 to 255 bytes on the target, passes at its create, which
can check and, under `dropDbs`, drop an occupied target database, and fails at
its `shardCollection`.

`ns` in logs and `namespace` in `finalization.unsuccessfulIndexes[]` are source
namespaces. `targetNs` and `targetNamespace` are added beside them when the
target namespace differs. A line names each once: the lines of a replicated
event, of the claim of a first write, of a clone task and of finalize. The
lines of the per-collection drops of a source `dropDatabase` carry the
database's `ns` and `targetNs`, not each collection's.

### Mapping collisions

A mapping collision is two source databases of one run that resolve to the
same target database at the same time. It takes an unmapped source database
with the name of another one's target, in the clone's inventory or first used
during replication.

A mapping collision fails the run under every collision resolution, `failColls`
included: at the start, before the clone copies anything, or during
replication, before the second source database's first write to the target
database. The databases of one event, such as both ends of a rename, are
classified together before either is checked for occupancy. The error names
both source databases and the target database. At the start, `/start` still
answers ok; read the collision from `/status`. Dropping the target database
doesn't fix a mapping collision: during replication that database holds the
first source database's data.

A source `dropDatabase` never touches a target database the run uses for
another source database: the drop does nothing and replication continues. A
target database the run has no record of is handled as
[without a mapping](#source-dropdatabase-and-release), so under `dropColls` a
selected drop still drops its collections. After a release, another source
database of the run can use the target database.

Under `dropColls` releasing a target database drops nothing by itself. A
source `dropDatabase` the filter selects as a whole has dropped every
collection and view in it before the release. One the filter selects only in
part drops nothing, so the target database can still hold a view, or a
collection the run doesn't track. The next source database meets them as any
other content of a `dropColls` target database: a name it creates is dropped
first, the rest stays.

### Privileges

The target user's roles are listed in
[Configure authentication](https://docs.percona.com/percona-clustersync-for-mongodb/install/authentication.html):
`restore`, `clusterMonitor`, `clusterManager` and `readWriteAnyDatabase`.

- `listDatabases` and `listCollections`: the run lists the target with
  `authorizedDatabases: false` and without `authorizedCollections`, so a
  missing privilege fails the run instead of hiding a namespace. Those roles
  grant both.
- `dropDatabase` on application databases: none of those roles grant it.
  `failDbs` and `dropDbs` need it from the first `dropDatabase` the run sends
  to the target. Without it the run fails with `Unauthorized`. Grant it to the
  target user through a custom role:

  ```javascript
  db.getSiblingDB("admin").createRole({
    role: "pcsmDropDatabase",
    privileges: [{ resource: { db: "", collection: "" }, actions: ["dropDatabase"] }],
    roles: [],
  });
  db.getSiblingDB("admin").grantRolesToUser("target", ["pcsmDropDatabase"]);
  ```

- `failColls` and `dropColls` need no new privilege.

### Recovery

| Failure | Operator action |
| --- | --- |
| Namespace collision at the start, before the clone | Clean up the target or pick another resolution, then a new `/start` |
| Namespace collision during replication | Remove the occupied target database (`failDbs`) or collection (`failColls`), then `pcsm resume --from-failure`; the failed event is replayed |
| `failColls`: collision on the run's own empty collection after a crash between its create and the next checkpoint | Drop that collection, then `pcsm resume --from-failure` |
| Rename into scope | A new run: stop every instance, run `pcsm reset`, clean the target, then `pcsm start`. `/start` is rejected for a run whose clone finished, and a resume replays the rename |
| Replayed rename with a partial or vanished outcome | The same as a rename into scope |
| Mapping collision at the start, before the clone | A new `/start` with a namespace filter or mapping that separates the two source databases |
| Mapping collision during replication | The run can't continue: `pcsm resume --from-failure` replays the same event and fails again, and a new `/start` is refused for a run whose clone finished. Stop every instance and run the full reset ([Resets and upgrades](../ha/README.md#resets-and-upgrades)), then start with a namespace filter or mapping that separates the two source databases. Handle the data the first run left on the target as for any fresh start: clean it up, or start with `dropDbs` or `dropColls` |
| Target namespace too long, before the clone | A new `/start` with a namespace filter that excludes the collection, or a shorter target name |
| Target namespace too long, during replication | The run can't continue, as for a mapping collision during replication: run the full reset, then start with a namespace filter that excludes the collection, or a shorter target name |
| `Unauthorized` on `dropDatabase` | Grant the action, then a new `/start` (start check) or `pcsm resume --from-failure` (replication) |
| Restore refuses a `failColls` collection record with no UUID or view definition (a corrupted or edited checkpoint); every instance relinquishes the lease | A new run: stop every instance, run `pcsm reset`, clean the target, then `pcsm start` |

### Operating condition

Keep other writers out of in-scope target databases (`failDbs`, `dropDbs`) or
away from the run's collection names (`failColls`) for the whole run, released
ones included. A run checks only its own record. It doesn't detect another
writer or coordinate with other runs on the same target, and no checkpoint makes
reuse of a released name by someone else safe. Under `failColls`, a create of
the same name with the same options in the moment before the run's own create
can be adopted (MongoDB 7.0+ answers it ok), another writer replacing one of the
run's collections mid-run receives the run's writes, and a view can change
between its comparison and the command.

A run saves a checkpoint holding the record of a target database (`failDbs`,
`dropDbs`) or collection (`failColls`) before its first write into it during
replication, so a run restored after a crash, a restart or a failover knows
what it created as its own. Each such first use waits for a full run
checkpoint. An interrupted initial clone isn't resumable: a new `/start` meets
what the earlier attempt copied as occupied. With `failDbs` or `failColls`,
clean it up or start with a dropping resolution.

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
