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
| `/start` | POST | Start with optional namespace filters, clone/repl tuning, and write concern |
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
| `usersAndRoles.users` | int | Users kept in sync; present only when the run syncs users and roles |
| `usersAndRoles.roles` | int | User-defined roles kept in sync |
| `usersAndRoles.lastSyncTime` | time | When the last pass without errors completed, omitted before the first |
| `usersAndRoles.userConflicts[]` | array | Source users not synced because the target has another user of that name |
| `usersAndRoles.roleConflicts[]` | array | Source roles not synced because the target has another definition of them |
| `usersAndRoles.error` | string | Error of the last pass, omitted when it succeeded |

Idle status omits initial-sync, optime, and finalization objects while numeric
counters remain zero. Optime is absent until a frontier is available.
Finalization is absent until requested; empty index reports are omitted.
Recovered finalized state retains completion, but not finalization timestamps
or unsuccessful-index reports.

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
`/finalize` succeeds, catalog finalization proceeds asynchronously.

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

## Users and roles sync

Change streams do not report users or roles, so a run replicates only data
unless it is started with `--sync-users-and-roles` (`pcsm start`, or
`PCSM_SYNC_USERS_AND_ROLES=true`) or `{"syncUsersAndRoles":true}` on `/start`.
The [`authsync`](authsync/authsync.go) package then keeps the target users
and user-defined roles in sync with the source:

- Before the clone of a new run, one pass copies them. Its failure fails the
  run, so missing privileges show up at once.
- While the run replicates, a pass runs every
  `--users-and-roles-sync-interval` (`usersAndRolesSyncInterval`, default 10s,
  at least 1s). Resume runs one at once. Errors are reported in
  `usersAndRoles.error` and retried by the next pass; they do not fail the run.
- Finalization runs a last pass, which picks up changes made while paused. Check
  `usersAndRoles` before cutover: an error there does not fail finalization.

A pass applies source changes in this order: roles (created or updated after the
roles they inherit), then users, then dropped users, then dropped roles.

| Source change | Target result |
| --- | --- |
| User created | Created with the same credentials, roles, custom data, restrictions, and `userId` |
| Password changed | New password authenticates; the old one no longer does |
| User roles, custom data, or restrictions changed | Replaced from the source |
| User dropped | Dropped, if PCSM synced it |
| Role created or changed (privileges, inherited roles, restrictions) | Created or updated |
| Role dropped | Dropped, if PCSM synced it; the source has already removed it from its users |

Passwords are never known to PCSM. A user is copied from `admin.system.users`
with its SCRAM-SHA-1 and SCRAM-SHA-256 hashes, so existing passwords keep
working. `$external` users (x.509, LDAP, Kerberos) are copied as they are; the
target must support their authentication mechanism. The feature uses only
MongoDB Community features and works with MongoDB Community, Enterprise, and
Percona Server for MongoDB, on replica sets and sharded clusters. Namespace
filters do not apply to users and roles.

Rules that protect the target:

- Only what PCSM synced is updated over a target change or dropped. Users and
  roles that exist only on the target are never touched.
- A target user is replaced only if it is a copy of the source user (same
  `userId`) or of a user PCSM wrote. A user created separately on the target,
  for example its own `admin` user, keeps its document and sessions and is listed
  in `usersAndRoles.userConflicts`. A role the target already had with another
  definition is listed in `roleConflicts`. Drop the target one, or make it
  identical, to have the next pass sync it.
- Roles have no `userId`. A synced role that is dropped and created again on the
  target, between two passes, stays PCSM's.
- The users PCSM authenticates to the target as, and the roles they hold, are
  never changed.
- A source role that is built in on the target is not synced.
- Changes to synced users and roles made on the target are reverted.

The ids PCSM keeps in sync are stored in the checkpoint (no credentials), so
drops are applied after a restart or failover, and a new run after
finalization continues with them.

Privileges:

| Cluster | Needs | Built-in roles |
| --- | --- | --- |
| Source | `find` on `admin.system.users` and `admin.system.roles` | `backup`, `root` |
| Target | `find`, `insert`, `update`, `remove` on `admin.system.users`; `rolesInfo`, `createRole`, `updateRole`, `dropRole` | `restore`, `root` |
| Sharded target | `invalidateUserCache` as well (optional) | `userAdminAnyDatabase`, `root` |

`backup` on the source and `restore` on the target are enough, and are what the
integration tests use; `userAdminAnyDatabase` alone cannot write
`admin.system.users`.

Users are written to `admin.system.users` directly, since no user management
command accepts stored credentials. Through mongos, PCSM then runs
`invalidateUserCache` so its mongos uses the new credentials at once. Other
mongos instances refresh within `userCacheInvalidationIntervalSecs` (30s by
default), as they do after any user change made through another mongos.
