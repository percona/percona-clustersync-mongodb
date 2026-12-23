# PCSM High Availability

Service-wide HA spans three places: [`ha/`](.) (lease, instance liveness, lease holding reports), [`../tenure.go`](../tenure.go) (ACTIVE tenure lifecycle), and [`../recovery.go`](../recovery.go) (checkpoint fence, restore, single writer). HA is always on. A lone instance is a PCSM group of one.

For pause/finalize deadlines and the target data write concern, see the migration reference: [Pausing change replication](../pcsm/README.md#pausing-change-replication) and [Target data write concern](../pcsm/README.md#target-data-write-concern).

## Roles and persistence

Exactly one instance holds the target lease `percona_clustersync_mongodb.lease`. It's ACTIVE and drives change replication. Every other live instance is STANDBY and can become ACTIVE. Each instance keeps a liveness document in `percona_clustersync_mongodb.instances`.

- Startup does one synchronous lease attempt before serving HTTP, so a sole instance with an available lease becomes ACTIVE without a transient STANDBY window.
- Every instance connects to source and target before election and runs the version and hello reads. A STANDBY source connection then carries only driver monitoring traffic. An unreachable or incompatible source fails startup, not a PCSM failover, and becoming ACTIVE skips connection setup.
- Lease expiry and renewal use MongoDB server time (`$$NOW`). A contender reads the stored `expiresAt`, never its own clock or TTL.
- Restarting a process gives it a new instance ID. It rejoins as STANDBY unless it later wins the election.

## Tenures and fencing

The lease term is a monotonic fencing token stored on the checkpoint document, and it's the only ordering of that document's writes.

- **Fence before restore.** A tenure fences the checkpoint at its lease term in `Restore` (creating the document when absent), then restores the checkpoint the fence returned. From then on every write under an older lease term is rejected. A write a previous tenure left on the wire either landed before the fence, so the tenure restored it, or lands after and is rejected.
- **One writer.** Within a tenure, `RunCheckpointing` serializes periodic and state-change checkpoints with the start and finalized transition saves and the saves that precede a clone's first copy write ([Starting a migration](../pcsm/README.md#starting-a-migration)) and a migration's first write into a new target database ([Namespace collisions](../pcsm/README.md#operating-condition)). Those saves' checkpoints are captured by the writer at the write, so they never replace a newer one. Both savers are installed before `Restore`, so a restored migration's first such save waits for the writer. It publishes a committed transition before capturing another checkpoint. It stops at the first fenced or unsettled write, and the tenure ends with it (`onCheckpointLost`). No later checkpoint of that lease term is ever written. Checkpoints carry no sequence number, and a write never creates the document.
- **Level, not events.** The lease loop reports `ha.Holding` (held or not, and at which lease term) after each attempt that settles it. `observeHolding` in `tenure.go` decides role, lease term and tenure, and reconciles against the latest report.
- **Tenure context.** Every ACTIVE tenure builds a fresh `pcsm.PCSM`, restores it, and owns one tenure context. Pipeline executions, the checkpoint loop and the state-change checkpoint derive from it.
- **Request admission.** Lifecycle requests are admitted after restore. A request that reaches a tenure still restoring waits within its own context. Otherwise the request gets 409 `not_active`. With no checkpoint, the pipeline stays idle until an explicit `/start`.
- **Ending a tenure.** Any loss of the lease (lease lost, lease deadline passed, holding reported at another lease term) or the checkpoint writer ending cancels the tenure context, joins its executions and discards the pipeline. It's never resumed. The next tenure restores from the checkpoint, the same path a restarted process takes, so an interrupted clone restores as failed and needs a new `/start`.
- **What a restore keeps.** The checkpoint carries the migration's write concern, namespace filters, [namespace mapping](../pcsm/README.md#namespace-mapping), [collision resolution](../pcsm/README.md#namespace-collisions), the migration's claims on target databases and collections, `pauseOnInitialSync` and clone and change replication tuning as requested. Tuning left on auto resolves on the instance that restores the migration, such as change replication workers from its CPU count, so run every instance on same-spec hosts.
- **`minTerm`.** No two tenures of one process write under the same lease term. A tenure opens only at or above `minTerm`, which sits above every lease term this process already ran. Holding reported below it is raised through the holder-only `AdvanceTerm`, and the tenure opens on the next report.
- **Containment only.** Cancellation isn't server-side fencing. A command already on the wire when the tenure ends may still apply. That includes a target `dropDatabase` sent by a [disownment](../pcsm/README.md#source-dropdatabase-and-disownment): it can land after the successor replayed the drop and rebuilt the database. This is accepted.

## Resets and upgrades

The fence assumes lease terms are never reused. That holds between full resets, which clear lease, recovery and instance state together (`pcsm reset`, or `--reset-state` at startup) with every instance stopped.

- A lease-only reset (`pcsm reset lease`) restarts lease terms at 1, below any surviving checkpoint's lease term, even with every instance stopped. The next instance then opens one tenure per lease term, each fenced, and climbs one lease term per two lease reports until it reaches the checkpoint's. Use the full reset instead.
- Nothing guards a reset under running instances, by design. A running instance's tenure ends on the report at the new lease term and reopens above its `minTerm`. Another instance that takes the reset lease climbs as above. Worse, a checkpoint write still on the wire from a pre-reset tenure outranks a post-reset fence at a lower lease term and brings the cleared checkpoint back.

Treat every reset as a stopped-system procedure.

| Command               | Effect                                              |
| --------------------- | --------------------------------------------------- |
| `pcsm reset`          | Clear lease, checkpoint, instance and legacy heartbeat state (preferred) |
| `pcsm reset lease`    | Hidden. Clear HA lease state only                   |
| `pcsm reset recovery` | Hidden. Clear the checkpoint only                   |
| `pcsm reset instances` | Hidden. Clear HA instance state only; `members` is an alias |

Reset commands bypass HTTP and connect straight to the target.

Earlier versions kept liveness documents in `percona_clustersync_mongodb.members`. A server ignores that collection, so a version change needs no reset for it; `pcsm reset` and `pcsm reset instances` drop it, which needs the `dropCollection` action on that namespace (the roles in [Privileges](../pcsm/README.md#privileges) grant it).

Run `pcsm reset instances` only with a binary that has it. Older binaries don't know the subcommand and run the full `pcsm reset` instead, clearing the lease and the checkpoint. PCSM 1.0.0 to 1.1.1 have `pcsm reset members` for the partial reset; earlier versions have neither.

### PCSM version changes

Non-disruptive upgrades aren't supported. A migration runs on one PCSM version on every instance, from `/start` until it's finalized: rolling upgrades, instances on different versions, and upgrades or downgrades during a migration aren't supported. Change the version between migrations, with every instance stopped.

An older version can ignore the settings it doesn't know in a migration's checkpoint, such as a [namespace mapping](../pcsm/README.md#namespace-mapping), restore the migration without them and replicate as if they were never set. A namespace mapping needs a server that supports it before `/start`: a v1.1.0 server ignores the `namespaceMapping` field and starts the migration unmapped, also when every instance runs it.

### 0.9 to 0.10

Stop every old server and run the full reset before upgrading. Startup rejects a legacy heartbeat younger than `StaleHeartbeatDuration` (35s) as evidence of a live pre-0.10 instance and accepts a stale marker. The full reset removes the legacy heartbeat collection. A checkpoint without a lease term decodes as lease term zero; startup does not universally reject that format.

### FCV changes

PCSM compares the source and target `featureCompatibilityVersion` only when a process starts. Running instances are not re-checked, and a STANDBY becoming ACTIVE does not repeat the check. If the source FCV is raised above the target's, any instance that restarts is rejected until the target FCV catches up, so raise the target FCV first.

## Lease TTL and failure timing

`--ha-lease-ttl` / `PCSM_HA_LEASE_TTL` defaults to 10s, must be at least 10s, and is truncated to whole milliseconds. Set the same value on every instance, because the lease holder's value sets both its local deadline and the stored expiry.

Fixed inputs from [`../config/const.go`](../config/const.go): lease renew and instance heartbeat every 3s, `HAOperationTimeout` 5s for lease attempts, lease releases, lease term advances, and instance heartbeats, stale instance after 9s. Checkpointing defaults to every 15s plus state changes; `--recovery-checkpoint-interval` overrides the interval.

HA and checkpoint writes inherit the client's majority write concern without a `wtimeout` ([`../mdb/connect.go`](../mdb/connect.go)). Checkpoint operations obey tenure cancellation and `--mongodb-operation-timeout` (5m default); server selection can fail earlier. Clone and change replication data writes use the migration's [target write concern](../pcsm/README.md#target-data-write-concern).

T is the lease TTL. The lease deadline and the checkpoint writer run independently, and whichever fails first ends the tenure. These are conditional estimates, not guarantees, and an immediate error can end a tenure sooner.

| Failure                                                                               | T = 10s                                                   | T raised                                                                                                              | Notes                                                                                                                                                         |
| ------------------------------------------------------------------------------------- | --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| No target server selectable (partition, no primary)                                   | 7 to 10s, lease deadline                                  | min(T less up to 3s, checkpoint writer: 30 to 45s with default intervals for a write issued during the outage, up to the operation timeout for one already on the wire) | The driver defaults to 30s server selection; PCSM does not expose an override. A shorter operation deadline can end selection earlier. |
| Writable primary, majority acknowledgement stalls (primary keeps its majority view)   | 7 to 10s, lease deadline                                  | min(T less up to 3s, operation timeout)                                                                               | Failed lease attempts report nothing until the deadline. If the primary loses its majority and steps down, the row above applies.                            |
| Majority up, data write concern unsatisfiable (`w:3`, one node down)                  | no transition                                             | no transition                                                                                                         | Lease and checkpoint writes still succeed. Data-write behavior is in [Target data write concern](../pcsm/README.md#target-data-write-concern).                      |
| ACTIVE process crash                                                                  | lease takeable T after the crashed holder's last renewal   | same, longer                                                                                                          | PCSM failover adds up to 3s of polling, the acquisition RPC and checkpoint restore before requests are admitted. A restarted sole instance stays STANDBY up to T. |

The 30 to 45s estimate combines the driver's 30s server-selection timeout with
up to one default 15s checkpoint interval before issuing the write. It assumes
no earlier write is still in flight. State-change saves can start sooner.

## API on STANDBY

`/status`, `/start`, `/pause`, `/resume` and `/finalize` reject otherwise valid STANDBY requests with HTTP 409 and JSON `error: "not_active"`. Wrong-method checks run first, so a malformed-method request need not return `not_active`. `/metrics` and `/debug/pprof/*` serve on every role, so probe health with `/metrics`, not `/status`.

The optional `me` / `role` / `group` envelope appears only when more than one live instance is observed. `group.members[]` can locate ACTIVE. An instance read failure, or seeing only one instance, omits it, so a lone instance keeps the pre-HA API byte for byte. `--group-name` / `PCSM_GROUP_NAME` names the PCSM group and is advisory.

## Monitoring

Every role exports these ([`../metrics/`](../metrics)):

| Metric                                                  | Type    | Meaning                                          |
| ------------------------------------------------------- | ------- | ------------------------------------------------ |
| `percona_clustersync_mongodb_ha_active`                 | Gauge   | 1 for ACTIVE, 0 for STANDBY                      |
| `percona_clustersync_mongodb_ha_term`                   | Gauge   | Current lease term                               |
| `percona_clustersync_mongodb_ha_role_transitions_total` | Counter | Per-instance role transitions                    |
| `percona_clustersync_mongodb_ha_info`                   | Gauge   | Constant 1 with `instance_id` and `group` labels |

`ha_info` is published once at startup in `main.go`. The Grafana **High Availability** row in [`../hack/metrics/grafana-board.json`](../hack/metrics/grafana-board.json) has:

- **Instance Roles**: a per-scrape-instance timeline. It's a roster of scrape series, not an instance liveness query.
- **Lease Term**: ACTIVE-only `max(...)`, holding the last sample through a brief gap and skipping STANDBY's initial zero.
- **Role Transitions**: per-instance `increase(...[$__range])`. 0 is stable, 1 is a warning, 3 or more means flapping.

Change replication and clone panels filter with `<metric> and on(instance) (percona_clustersync_mongodb_ha_active == 1)` so the frozen gauges of an instance that is no longer ACTIVE don't render. Rate panels keep instance identity rather than summing. Old increments stay in `rate()` until the window passes them.

Dashboard capacity lines are fixed reference thresholds, not values discovered
from runtime queue configuration.

`make metrics-up` and `hack/ha/run.sh` each create the external `pcsm-metrics` network, so either can start first. MongoDB clusters must start before HA. `make metrics-down` keeps the network. Prometheus scrapes `pcsm0:2242`, `pcsm1:2243` and `pcsm2:2244` every 5s over Docker DNS; targets stay down until HA starts, and a host PCSM bound to loopback is unreachable from the container.

The bundled stack binds Prometheus to `127.0.0.1:9090` and Grafana to
`127.0.0.1:3000`. Grafana grants anonymous Admin access; keep these bindings on
loopback.

## Local HA drill

Start one topology first, per [Running PCSM locally](../CONTRIBUTING.md#running-pcsm-locally). Run these from the repository root. `hack/ha/` builds `pcsm:dev` and runs `pcsm0`, `pcsm1` and `pcsm2` on the topology's Docker network with host loopback API ports 2242 to 2244.

Stop any standalone PCSM server before using `--reset`; the script stops only
its managed PCSM group.

```bash
./hack/ha/run.sh rs --reset       # Or: ./hack/ha/run.sh sh --reset
./hack/ha/status-group.sh         # PORT | INSTANCE_ID | HOST | ROLE | STATE | LEASE_TERM
./hack/ha/kill-active.sh          # Hard-kill ACTIVE; restart after 5s
./hack/ha/kill-active.sh 15       # Override restart delay
./hack/ha/kill-active.sh --no-restart
./hack/ha/status-active.sh        # Full status of observed ACTIVE
docker logs -f pcsm0
./hack/ha/stop.sh
./bin/pcsm status --port 2243     # Any published port works from the host
```

- `--reset` stops the old PCSM group before clearing lease, instance and checkpoint state.
- A 5s restart doesn't mean another instance is already ACTIVE. PCSM failover waits for the TTL.
- `status-active.sh` and `kill-active.sh` need the multi-instance envelope and can report no ACTIVE when it's omitted.
- Stop HA containers before removing their cluster network; `./hack/cleanup.sh` does that by default.
