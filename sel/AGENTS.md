# NAMESPACE RESOLUTION KNOWLEDGE

## OVERVIEW

Score 11; distinct namespace-resolution domain. Owns the scope, namespace filter matching, namespace mapping admission, and rename classification. Stateless; never reads MongoDB.

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Filter matching | `sel.go` | `filterMap`, `selects`; `MakeFilter`/`NSFilter` have no callers outside `sel` |
| Scope | `scope.go` | `Scope.Selected`, `DatabaseSelected`, `HasSelectedCollection` |
| Server temporary collections | `scope.go:IsServerTemporary` | Generated-name regexp; scope extension below |
| Scope-crossing renames | `scope.go:Rename` | `RenameKind`: inside, outside, out of scope, into scope |
| Mapping admission | `resolver.go:NewResolver` | Ordered checks over sorted source keys; first failure wins |
| Mapping restore | `resolver.go:RestoreResolver` | Integrity only: portable names, no reserved or duplicate target; admission-only rules skipped |
| Target namespace length | `resolver.go:CheckTargetNamespace` | `MaxNamespaceBytes` 255, `MaxShardedNamespaceBytes` 235 |
| Tests | `resolver_test.go`, `scope_test.go`, `sel_test.go` | Admission, selection, rename tables |

Consumers: `pcsm/migration_settings.go`, `pcsm/catalog`, `pcsm/clone`, `pcsm/repl` (`scope_rename.go`, `worker.go`, `bulk.go`).

## CONVENTIONS

- Exclusion beats inclusion; an include list denies by default; empty lists select everything; `db.*` selects a whole database.
- `DatabaseSelected` asks with an empty collection name: `db.*` and exact `db` select a `dropDatabase`, `db.orders` does not.
- `WithServerTemporaryCollections` extends ordinary selection: a server temporary name is also in scope when its database has a selected collection, unless an explicit exclusion names it.
- Zero `Resolver` selects everything and maps nothing; `Unmapped(scope)` builds a resolver without a mapping.
- `Target` resolves one hop: pass a source database, never an already resolved name.
- Only a mapped database can lengthen a namespace; unmapped ones always pass `CheckTargetNamespace`.
- Reserved targets (`admin`, `config`, `local`, PCSM database) and duplicate targets compare ASCII case-insensitively.
- Mapping a database to itself is accepted. A target that could also be selected as a source passes admission; a mapping collision needs two source databases resolving to that target at the same time.
- `Mapping()` returns a copy. Errors carry `invalid namespace mapping` or `invalid stored namespace mapping` prefixes.

## ANTI-PATTERNS

- Never read MongoDB or keep mutable state here; resolution is pure.
- Never make `RestoreResolver` stricter than `NewResolver`: every admitted mapping must restore from its checkpoint.
- Never match the namespace filter against mapped names; it matches original-source names.
- Never chain `Target` calls over resolved names.
- Never let a server temporary name override an explicit exclusion.

<!-- End of init-deep baseline. -->
