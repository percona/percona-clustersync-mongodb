# LOCAL ENVIRONMENT TOOLING KNOWLEDGE

## OVERVIEW

Score 6 (47 files, 4 subdirs); kept below the threshold as a distinct operator-tooling domain: local topologies, HA drills, monitoring, diagnostics. Subdirectories are too small for their own files.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Shared shell helpers | `util` | Compose, mongosh, replica-set init, and readiness helpers |
| Start replica sets | `rs/run.sh` | Source `rs0` (`rs00-02`), target `rs1` (`rs10-12`) |
| Rebuild replica sets | `rs/recreate-cluster.sh` | Stop, wipe `rs_*` volumes, restart, re-init source and/or target |
| Start sharded clusters | `sh/run.sh` | Config servers, shards, mongos, variable shard counts |
| Start a PCSM group | `ha/run.sh` | Three PCSM instances attached to an existing cluster network |
| Run PCSM failover drill | `ha/kill-active.sh` | ACTIVE instance termination and restart behavior |
| Inspect HA roles | `ha/status-group.sh` | Port, instance, role, state, lease term |
| Read ACTIVE status | `ha/status-active.sh` | Full `/status` of the instance reporting `role: ACTIVE` on 2242-2244; finds none without the envelope (one live instance) |
| Stop a PCSM group | `ha/stop.sh` | Removes PCSM group containers; clusters keep running |
| Clean environments | `cleanup.sh` | Ordered removal of PCSM, RS, sharded, and HA resources |
| Run metrics stack | `metrics/` | Prometheus and Grafana compose/config |
| Ad hoc MongoDB tools | `*.py` | Change streams, write monitoring, data load/compare |

## CONVENTIONS

- Shell topology scripts source `hack/util` for Docker Compose and mongosh helpers.
- Sharded topology uses Compose project `s1` and network `s1_default`; RS uses `rs_default`. HA joins the selected existing network.
- `SRC_SHARDS` and `TGT_SHARDS` select one to three shards independently.
- On 8.x, `hack/sh/run.sh` converts each config server to a config shard; `SRC_DEDICATED_CONFIGSVR=1` / `TGT_DEDICATED_CONFIGSVR=1` skips that so the FCV can be lowered.
- Image tag precedence: `SRC_MONGO_VERSION` / `TGT_MONGO_VERSION`, then `MONGO_VERSION`, then the compose default. Keep it and the advertised hostnames consistent with the local setup reference.
- Host and container ports differ for target mongos: host `29017`, container `27017`.
- `PCSM_HA_LEASE_TTL` configures all three HA containers; unset or empty uses the server default.
- Changes to cleanup ordering must preserve HA shutdown before cluster network removal.
- Keep scrape targets, host bindings, and drill behavior aligned with the HA reference.

## ANTI-PATTERNS

- Never remove a cluster network before stopping PCSM HA containers attached to it.
- Never use host port `29017` from inside the target mongos container.
- Never run `sh/recreate-cluster.sh` against the `sh/run.sh` topology: it wipes `sh_*` volumes (project `sh`, not `s1`), always rebuilds three shards per side, and skips config-shard conversion.
- Never raise shard counts beyond the three configured service/port slots.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Read [local setup and diagnostics](../CONTRIBUTING.md#running-pcsm-locally)
before running topology tools. Read [HA operations](../ha/README.md) before
changing HA drills or monitoring.
