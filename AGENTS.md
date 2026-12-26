# PROJECT KNOWLEDGE BASE

**Generated:** 2026-12-17T00:28:09.676Z
**Commit:** 0a6c3d3
**Branch:** glossary-vocabulary

## OVERVIEW

Percona ClusterSync for MongoDB (PCSM): Go service for initial sync plus continuous change replication between replica sets or sharded clusters. One binary = HTTP server, HTTP client subcommands, direct reset of PCSM group state; MongoDB-backed HA always on. Go 1.27, mongo driver v2, Cobra/Viper, zerolog, Prometheus.

## STRUCTURE

```text
./
|-- main.go               # CLI, HTTP server/client, startup, reset subcommands
|-- recovery.go           # Checkpoint fence/restore and single checkpoint writer
|-- transition_checkpoint.go # Start and finalize checkpoint handoff
|-- tenure.go             # ACTIVE tenure lifecycle controller
|-- config/ ha/ mdb/      # Flags/env, lease+instance liveness, driver boundary
|-- pcsm/                 # Pipeline state machine; catalog/ clone/ repl/
|-- errors/ util/         # Global helpers (root-owned, no child guide)
|-- log/ metrics/ sel/    # Logging, telemetry contract, namespace resolution
|-- hack/ tests/          # Local topologies/HA drill/monitoring, Python E2E
`-- .github/ packaging/   # Root-owned CI and release automation
```

## WHERE TO LOOK

Child guides own local invariants; read one before changing its domain.

| Task | Location | Notes |
| --- | --- | --- |
| CLI, HTTP routing, startup | `main.go` | `startRequest` defines `/start` body |
| Checkpoint fencing, tenures | `recovery.go`, `tenure.go`, `transition_checkpoint.go` | Read `ha/README.md` |
| Lease, instance liveness, lease terms, timing | `ha/AGENTS.md` | |
| Flags, `PCSM_*` env, defaults, write concern | `config/AGENTS.md` | Hidden/deprecated flags there |
| Driver policy, retry, version/FCV | `mdb/AGENTS.md` | |
| Namespace filter, scope, mapping | `sel/AGENTS.md` | |
| States, pause/finalize, recovery | `pcsm/AGENTS.md` | Includes `pausing` |
| Target catalog, claims, collisions, indexes | `pcsm/catalog/AGENTS.md` | |
| Clone, presplit | `pcsm/clone/AGENTS.md` | |
| Change replication, DDL replay, resume point | `pcsm/repl/AGENTS.md` | |
| Logging; metrics, Grafana panels | `log/AGENTS.md`; `metrics/AGENTS.md` | |
| Hosts, topologies, cleanup, HA drill | `hack/AGENTS.md` | |
| E2E fixtures, CI vs local scope | `tests/AGENTS.md` | |
| CI, packaging, PR/issue automation | `.github/workflows/`, `.github/opencode/`, `packaging/` | No child guide; `opencode*`/`jira-*` workflows publish to PRs and Jira |

## CODE MAP

Refs: `gopls references` count per symbol, declaration excluded, default build tags (`integration`-tagged tests not counted).

| Symbol | Type | Location | Refs | Role |
| --- | --- | --- | --- | --- |
| `pcsm.PCSM` / `pcsm.New` | struct/func | `pcsm/pcsm.go` | 103/25 | Pipeline, fresh per tenure |
| `clone.Clone` / `repl.Repl` / `catalog.Catalog` | struct | `pcsm/{clone,repl,catalog}/` | 34/123/154 | Pipeline components |
| `sel.Resolver` / `NewResolver` | struct/func | `sel/resolver.go` | 113/28 | Namespace resolution |
| `createServer` / `runServer` | func | `main.go` | 1/1 | Connect, version compat, register instance, first lease tick / serve HTTP |
| `server.Handler` / `admit` / `writeNotActive` | method | `main.go` | 1/7/2 | Routes API, `/metrics`, pprof; 409 `not_active` gate |
| `startRequest` | struct | `main.go` | 17 | `/start` body; pointer fields = omitted vs zero |
| `Restore` | func | `recovery.go` | 3 | Fence checkpoint at lease term, then recover |
| `RunCheckpointing` / `DoCheckpoint` | func | `recovery.go` | 2/2 | Single checkpoint writer; never creates the checkpoint document |
| `openTenure` / `endTenure` / `onCheckpointLost` | method | `tenure.go` | 1/4/3 | ACTIVE tenure; `minTerm` = lease term + 1 |
| `mdb.CheckVersionCompat` | func | `mdb/version.go` | 3 | Version/FCV compatibility gate (`GetFCV`/`CheckFCVCompat`); rules in `mdb/AGENTS.md` |
| `Instance.SetRole` | method | `ha/instance.go` | 12 | Role/lease term gauges, transition counter |
| `errors.Wrap` | func | `errors/errors.go` | 399 | Project error wrapping |
| `util.CtxWithTimeout` | func | `util/context.go` | 42 | Bounded op; nil parent -> Background |

## CONVENTIONS

- Use project `errors.Wrap`/`Wrapf`/`Join`, not stdlib; `Wrap(nil, ...)` returns nil.
- Bound MongoDB ops with `util.CtxWithTimeout(ctx, <op-specific const>, fn)`, e.g. `config.DisconnectTimeout`.
- Format: `goimports -local github.com/percona` plus `gofumpt -extra`; `make lint` enforces both.
- Go unit tests: `-race`, testify `assert`/`require`, table-driven; `t.Parallel()` only for independent cases.
- `nolint` narrow and justified (`wrapcheck` for intentional driver errors, `gochecknoglobals`, `err113`, `gosec`); `nolintlint` flags unused directives and those without a linter or a reason; review judges the reason.
- Code changes: run `make lint`, `make test`, `make test-integration`, `make pytest` where prerequisites exist; report blocked checks.

## ANTI-PATTERNS (THIS PROJECT)

- Never call the resume point wholly applied: it is inclusive, and the change at it may not be applied.
- Never run any `pcsm reset*` while a server runs; resets are stopped-system procedures. Prefer full `pcsm reset` (or `--reset-state`) over hidden `reset lease`: that partial reset can restart lease terms below a surviving checkpoint's lease term.
- Never switch RS/sharded topologies without stopping PCSM, then running `./hack/cleanup.sh` (destructive: removes cluster volumes): host ports overlap.
- Never probe health with `/status`: STANDBY returns 409 `not_active`. Use `/metrics`.
- Never require the `me`/`role`/`group` envelope: present only with >1 observed live instance.
- Never change telemetry without checking `metrics/AGENTS.md` and its dashboard contract.
- Never infer Go coverage from packaging builds or equate local E2E scope with CI selection.

## UNIQUE STYLES

- Server on localhost:2242 by default; `status/start/pause/resume/finalize` subcommands are HTTP clients; reset/version bypass HTTP.
- `/status` GET; `/start`, `/pause`, `/resume`, `/finalize` POST; `/metrics`, `/debug/pprof/*` on every role. Wrong-method check precedes role check.
- Pause lifecycle: `running -> pausing -> paused`. `pausing` means the request was accepted and work is draining; only a live `paused` confirms the stop (a restored `paused` may be a checkpointed `pausing`).
- Finalize needs `initialSync.completed`, except a retry while already `finalizing`; a running migration pauses first. Deadline and retry behavior: [migration reference](pcsm/README.md#pausing-change-replication).
- Failed change replication resumes only explicitly: `--from-failure` / `{"fromFailure":true}`; interrupted clone restores as failed, needs new `/start`.
- Local topology and exact URI/hosts setup: [CONTRIBUTING.md](CONTRIBUTING.md#running-pcsm-locally).

## COMMANDS

```bash
make build              # bin/pcsm
make test-build         # race debug bin/pcsm_test
make test               # race unit tests
make test-integration   # Docker; -tags integration -count=1 -timeout 10m: . catalog clone repl mdb ha
make lint; make lint-py; make fmt-py   # golangci-lint; ruff
make pytest             # live-cluster E2E; slow skipped unless --runslow
./hack/rs/run.sh        # one topology; sharded alternative: ./hack/sh/run.sh
make metrics-up; make metrics-down
```

## NOTES

- `Starting HTTP server at ...` logs before socket bind: not a readiness signal.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

### Regeneration

Regenerate the baseline above the marker; preserve and reconcile this tail separately. The marker is a project convention, not built-in `init-deep` protection. Before any `--create-new` run, retain authored tails; afterward compare them before accepting the result. Existing whole-file line limits still include these short supplements. The generated header records the baseline scan, not later authored-note revisions.

### Reference owners

Read [HA](ha/README.md) before changing election, tenure, recovery, HA-facing HTTP, or PCSM failover tooling, including files outside `ha/`.

| Topic | Canonical reference |
| --- | --- |
| States, status, pause/finalize, target write concern | [Migration/API](pcsm/README.md) |
| HA, fencing, PCSM failover, resets/upgrades, monitoring, drills | [HA](ha/README.md) |
| Vocabulary: terms to use and terms to avoid | [Glossary](GLOSSARY.md) |
| Local setup, configuration, diagnostics | [Contributing](CONTRIBUTING.md#running-pcsm-locally) |
| Tests, CI matrix and QA branch selection | [Contributing](CONTRIBUTING.md#running-tests-locally) |

### Function order within a file

- Applies to Go files, production and tests. Helpers are unexported functions and methods. Not helpers, so they keep their place: tests, `main`, constructors (`new...` whose first result is a type of the same file), and methods called from outside their type and its constructors.
- A caller is a top-level function or a method that references the helper, passing it as a callback included. References in its nested functions are its own; a helper calling itself is not a caller. Callers in other files count; tests count only for test helpers.
- One caller, in the same file: directly below that caller, in the order it is first referenced, followed by its own helpers. Types, constants and variables used only by this caller and the helpers below it may sit in between, with their methods.
- Several callers: at the end of the file. Shared methods go there only when the file is mostly about their type, otherwise to the end of their type's methods.
- More callers in other files than in this one: no fixed place.
- When a change adds or removes a helper's second caller, move the helper in the same change.

### Version changes

A migration runs on one PCSM version on every instance; non-disruptive upgrades aren't supported ([PCSM version changes](ha/README.md#pcsm-version-changes)). Scope compatibility designs and reviews to one version per migration: version skew between instances and version changes mid-migration need no handling.

### Maintainer context

These practices require maintainer access and explicit authorization; verify current external policy and availability before acting. They are not public contributor requirements.
- Existing QA practice pushes approved fixes directly to the selected ticket branch in `Percona-QA/psmdb-testing`, without a QA PR.
- Jenkins entry: `hetzner-pcsm-functional-tests` at <https://psmdb.cd.percona.com/view/PCSM/> (not verified by this repository). Existing hosting preference is Hetzner for cost, with AWS for capacity-stuck builds.
