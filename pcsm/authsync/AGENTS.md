# USERS AND ROLES SYNC KNOWLEDGE

## OVERVIEW

Distinct security-metadata domain. Keeps target users and user-defined roles in sync with the source by polling, since change streams do not report them. Opt-in per run (`syncUsersAndRoles`).

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Change pass lifecycle, status, checkpoint | `authsync.go` | `Syncer.Sync`, `Run`, `Checkpoint`, `Recover` |
| Change what a pass decides | `plan.go` | Pure `makePlan`, `orderRoles`; managed/protected sets |
| Change how a pass writes | `apply.go` | Role commands, direct `admin.system.users` writes, cache invalidation |
| Change cluster reads | `read.go` | Source `find`, target `find` + batched `rolesInfo`, `connectionStatus` |
| Change comparison | `model.go` | Raw user docs, canonical role form, `userId` identity |
| Test decisions | `plan_test.go` | Table-driven, no MongoDB |
| Test live behavior | `authsync_integration_test.go` | Auth-enforcing containers, least privileges; `MONGO_IMAGE`/`MONGO_VERSION` |
| Pipeline wiring | `../pcsm.go` | `startUsersAndRolesSync`, final pass in `startFinalize` |
| E2E | `../../tests/test_users_roles.py` | Login with source passwords on the target |

## CONVENTIONS

- Source reads `admin.system.users`/`admin.system.roles` with `find` (`backup`). Target roles are read with `rolesInfo`, never `find` on `admin.system.roles`: `restore` cannot read it.
- Roles go through `createRole`/`updateRole`/`dropRole`, created or updated after the roles they inherit; `restore` cannot write `admin.system.roles`.
- Users are written to `admin.system.users` with the source bytes (no command accepts stored SCRAM hashes). Order per pass: roles, users, user drops, role drops.
- `RoleNotFound` (31) also means a missing inherited role: `upsertRole` only falls back to `createRole` for the role itself.
- `rolesInfo` wraps `authenticationRestrictions` in an extra array; `parseRole` flattens it so `canon` matches the stored form.
- Users compare by bytes, then field-order-insensitive canonical form. Roles compare by `canon` (sorted privileges/actions/inherited roles, merged resources).
- Ownership: a target user is updated only if it has the source `userId` or the `userId` recorded in the managed set; otherwise it is a conflict. Roles have no identity and are owned by managed id.
- Managed users carry their target `userId` in the checkpoint; no credentials are persisted.
- Protected: target connection users (`connectionStatus`) and every role they hold, transitively; target built-in roles.
- Through mongos, direct user writes need `invalidateUserCache` (best effort); other mongos refresh within `userCacheInvalidationIntervalSecs`.
- `passMu` serializes passes; `mu` guards status and managed set. Lock order in the pipeline is `p.lock -> mu`; the Syncer never takes pipeline locks.
- A canceled pass records nothing in the status.

## ANTI-PATTERNS

- Never overwrite or drop a target user whose `userId` PCSM cannot prove is its copy: replacing a user with another `userId` ends its sessions (the target's own `admin` user, for example).
- Never drop users or roles that are not in the managed set.
- Never change the target connection user or its roles.
- Never persist or log credentials; log ids only.
- Never use `_mergeAuthzCollections`: with `drop:false` it silently skips existing users (password changes are lost), with `drop:true` it deletes target-only users.
- Never treat a later pass error as a pipeline failure; only the first pass before a new clone fails the run.
- Never depend on Enterprise-only commands; Community support is a requirement.

<!-- End of init-deep baseline. -->
