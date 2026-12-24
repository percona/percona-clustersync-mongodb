# HIGH AVAILABILITY KNOWLEDGE

## OVERVIEW

Score 12; distinct election domain. Owns instance liveness, leases, lease holding reports, and monotonic lease terms.

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| HA data model | `ha.go` | `Role`, `LeaseTerm`, `InstanceInfo`, `Lease` |
| Instance lifecycle | `instance.go` | `JoinGroup`, heartbeat, `SetRole`, liveness queries |
| Election | `lease.go` | Acquire/renew, bootstrap, deadline, `Holding`/`Observer`, `AdvanceTerm` |
| Reset helpers | `lease.go:DeleteLease`, `instance.go:DeleteInstances` | Used only by stopped-system resets |
| Tenure controller | `../tenure.go` | `observeHolding`, `minTerm`, tenure context, admission |
| Checkpoint fence | `../recovery.go` | `Restore` fence, `RunCheckpointing`, checkpoint contract |
| Timing constants | `../config/const.go` | `LeaseRenewInterval`, `InstanceHeartbeatInterval`, `HAOperationTimeout`, `LeaseTTL` |
| Unit tests | `lease_test.go`, `instance_test.go` | Attempt outcomes and holding reports |
| Live PCSM failover tests | `*_integration_test.go` | MongoDB-backed contention and lease acquisition |

## CONVENTIONS

- The lease document is election truth; instance role and lease term advertise the observer's state.
- Lease holding is a level reported after every attempt that settles it.
- Canceled attempts report nothing. Failed attempts report nothing while held within the deadline, and report lost past it or when not held.
- Expiry uses server time (`$$NOW`); bootstrap timestamps remain provisional until a server-clock renewal.
- `AdvanceTerm` uses `$max` and works only for the current lease holder.
- Lease attempts, lease release, lease term advance, and heartbeat use `HAOperationTimeout`. Instance reads, instance removal, and reset helpers inherit caller/client deadlines.
- `Release` stops competing for shutdown; `RelinquishLease` gives up the lease and keeps the loop.

## ANTI-PATTERNS

- Never decide a role inside `ha`; report holding and let the observer derive it.
- Never upsert during bootstrap or retry duplicate-key acquisition as a service failure.
- Never decrement or reuse a lease term after another instance acquires the lease.
- Never count renewals as role transitions; `SetRole` increments only on a role change.

<!-- End of init-deep baseline. -->

## PROJECT NOTES

Read [README.md](README.md) before changing HA behavior, timing, resets, or drills.
Keep the operational contract there current. For collector or dashboard changes,
follow [metrics guidance](../metrics/AGENTS.md).
