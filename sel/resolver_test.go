package sel_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

const (
	admissionPrefix = "invalid namespace mapping: "
	restorePrefix   = "invalid stored namespace mapping: "
)

// Characters no database name may hold on any platform.
const portableForbidden = "\x00/\\. \"$"

// Characters only a target database name is refused for, and only at
// admission: a source on Linux can hold them.
const platformForbidden = "<>:|?"

// resolverCase is one row of a resolver constructor table.
type resolverCase struct {
	name    string
	include []string
	exclude []string
	mapping map[string]string
	// wantErr is the error text after the constructor's prefix; empty for an
	// accepted row.
	wantErr string
	// targets lists the expected [sel.Resolver.Target] of an accepted row,
	// by source database.
	targets map[string]string
}

type resolverConstructor func(
	include, exclude []string, mapping map[string]string, opts ...sel.ScopeOption,
) (sel.Resolver, error)

func TestResolverSelected(t *testing.T) {
	t.Parallel()

	constructors := []struct {
		name    string
		build   resolverConstructor
		mapping map[string]string
	}{
		{"admission, nil mapping", sel.NewResolver, nil},
		{"admission, empty mapping", sel.NewResolver, map[string]string{}},
		{"restore, nil mapping", sel.RestoreResolver, nil},
		{"restore, empty mapping", sel.RestoreResolver, map[string]string{}},
		// Restore does not ask whether the filter selects the source, so it
		// builds a mapped resolver for every row of the matrix.
		{"restore, with a mapping", sel.RestoreResolver, map[string]string{
			"db_0": "db_1", "test_db1": "elsewhere", "db": "DB", "any_db": "another_db",
		}},
	}

	for _, tt := range filterCases() {
		for _, ctor := range constructors {
			t.Run(tt.name+"/"+ctor.name, func(t *testing.T) {
				t.Parallel()

				resolver, err := ctor.build(tt.includeFilter, tt.excludeFilter, ctor.mapping)
				require.NoError(t, err)

				filter := sel.MakeFilter(tt.includeFilter, tt.excludeFilter)

				// Every collection name of the row is probed in every database
				// of the row, together with the empty collection the
				// dispatcher uses for database-level events.
				probes := map[string]struct{}{"": {}}

				for db, colls := range tt.testNamespaces {
					for coll, expected := range colls {
						probes[coll] = struct{}{}

						assert.Equal(t, expected, resolver.Selected(db, coll), "Selected(%q, %q)", db, coll)
					}
				}

				for db := range tt.testNamespaces {
					for coll := range probes {
						assert.Equal(t, filter(db, coll), resolver.Selected(db, coll),
							"Selected(%q, %q) differs from MakeFilter", db, coll)
					}
				}
			})
		}
	}
}

func TestResolverZeroValue(t *testing.T) {
	t.Parallel()

	var resolver sel.Resolver

	assert.True(t, resolver.Selected("db", "coll"))
	assert.True(t, resolver.Selected("db", ""))
	assert.True(t, resolver.Selected("", ""))
	assert.Equal(t, "db", resolver.Target("db"))
	assert.Empty(t, resolver.Target(""))
	assert.Nil(t, resolver.Mapping())
}

func TestResolverAdmission(t *testing.T) {
	t.Parallel()

	for _, tt := range admissionCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertResolverCase(t, sel.NewResolver, admissionPrefix, tt)
		})
	}
}

func TestResolverAdmissionCharacters(t *testing.T) {
	t.Parallel()

	for _, tt := range admissionCharacterCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertResolverCase(t, sel.NewResolver, admissionPrefix, tt)
		})
	}
}

func TestResolverRestore(t *testing.T) {
	t.Parallel()

	for _, tt := range restoreCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertResolverCase(t, sel.RestoreResolver, restorePrefix, tt)
		})
	}
}

// restoreCases returns the rows specific to [sel.RestoreResolver].
func restoreCases() []resolverCase {
	target64 := longName(64)

	return []resolverCase{
		// Accepted: admission-only rules are not re-run.
		{
			name:    "source the stored filter does not select",
			include: []string{"q.*"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "source the stored filter excludes",
			exclude: []string{"a.*"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "target with <",
			mapping: map[string]string{"a": "x<y"},
			targets: map[string]string{"a": "x<y"},
		},
		{
			name:    "source with *",
			mapping: map[string]string{"a*": "b"},
			targets: map[string]string{"a*": "b"},
		},

		// Refused: not one database name.
		{
			name:    "target is a collection namespace",
			mapping: map[string]string{"a": "x.y"},
			wantErr: forbiddenCharacter(targetDatabase("x.y", "a"), '.'),
		},
		{
			name:    "source is a collection namespace",
			mapping: map[string]string{"a.b": "c"},
			wantErr: forbiddenCharacter(sourceDatabase("a.b"), '.'),
		},
		{
			name:    "source with a slash",
			mapping: map[string]string{"src/": "dst"},
			wantErr: forbiddenCharacter(sourceDatabase("src/"), '/'),
		},
		{
			name:    "target with a slash",
			mapping: map[string]string{"a": "x/y"},
			wantErr: forbiddenCharacter(targetDatabase("x/y", "a"), '/'),
		},
		{
			name:    "empty target",
			mapping: map[string]string{"a": ""},
			wantErr: targetDatabase("", "a") + ": name is empty",
		},
		{
			name:    "empty source",
			mapping: map[string]string{"": "b"},
			wantErr: sourceDatabase("") + ": name is empty",
		},
		{
			name:    "target of 64 bytes",
			mapping: map[string]string{"a": target64},
			wantErr: tooLong(targetDatabase(target64, "a"), target64),
		},
		{
			name:    "source of 64 bytes",
			mapping: map[string]string{target64: "b"},
			wantErr: tooLong(sourceDatabase(target64), target64),
		},

		// Refused: check 2.
		{
			name:    "target admin",
			mapping: map[string]string{"a": "admin"},
			wantErr: targetDatabase("admin", "a") + ": name is reserved",
		},
		{
			name:    "target Config",
			mapping: map[string]string{"a": "Config"},
			wantErr: targetDatabase("Config", "a") + ": name is reserved",
		},
		{
			name:    "target local",
			mapping: map[string]string{"a": "local"},
			wantErr: targetDatabase("local", "a") + ": name is reserved",
		},
		{
			name:    "target is the PCSM database",
			mapping: map[string]string{"a": config.PCSMDatabase},
			wantErr: targetDatabase(config.PCSMDatabase, "a") + ": name is reserved",
		},

		// Refused: check 1.
		{
			name:    "two sources, targets differing only by case",
			mapping: map[string]string{"a": "b", "c": "B"},
			wantErr: `source databases "a" and "c" resolve to target databases "b" and "B", ` +
				"which differ only in ASCII case",
		},
		{
			name:    "two sources, one target",
			mapping: map[string]string{"a": "b", "c": "b"},
			wantErr: `source databases "a" and "c" resolve to the same target database "b"`,
		},

		// Order: names, then check 2, then check 1.
		{
			name:    "order: source name before target name",
			mapping: map[string]string{"a": "t/u", "b.x": "t"},
			wantErr: forbiddenCharacter(sourceDatabase("b.x"), '.'),
		},
		{
			name:    "order: target name before check 2",
			mapping: map[string]string{"a": "admin", "b": "t/u"},
			wantErr: forbiddenCharacter(targetDatabase("t/u", "b"), '/'),
		},
		{
			name:    "order: check 2 before check 1",
			mapping: map[string]string{"a": "t", "b": "T", "c": "local"},
			wantErr: targetDatabase("local", "c") + ": name is reserved",
		},
	}
}

func TestResolverRestoreCharacters(t *testing.T) {
	t.Parallel()

	for _, tt := range restoreCharacterCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertResolverCase(t, sel.RestoreResolver, restorePrefix, tt)
		})
	}
}

// restoreCharacterCases applies the portable forbidden-character checks to
// source keys and targets alike; admission-only characters remain accepted.
func restoreCharacterCases() []resolverCase {
	return characterCases(portableForbidden, portableForbidden)
}

// TestResolverRestoreAcceptsAdmitted proves that a migration admitted by
// [sel.NewResolver] restores: restore gives the same resolver for every
// admitted row.
func TestResolverRestoreAcceptsAdmitted(t *testing.T) {
	t.Parallel()

	admitted := 0

	for _, tt := range append(admissionCases(), admissionCharacterCases()...) {
		if tt.wantErr != "" {
			continue
		}

		admitted++

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertResolverCase(t, sel.RestoreResolver, restorePrefix, tt)

			started, err := sel.NewResolver(tt.include, tt.exclude, tt.mapping)
			require.NoError(t, err)

			restored, err := sel.RestoreResolver(tt.include, tt.exclude, tt.mapping)
			require.NoError(t, err)

			assert.Equal(t, started, restored)
		})
	}

	assert.Positive(t, admitted)
}

func TestResolverCopiesInputs(t *testing.T) {
	t.Parallel()

	constructors := map[string]resolverConstructor{
		"admission": sel.NewResolver,
		"restore":   sel.RestoreResolver,
	}

	for name, build := range constructors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			include := []string{"a.x", "a.y", "c.*"}
			exclude := []string{"a.y"}
			mapping := map[string]string{"a": "b"}
			want := maps.Clone(mapping)

			resolver, err := build(include, exclude, mapping)
			require.NoError(t, err)

			assertVerdicts := func(when string) {
				assert.True(t, resolver.Selected("a", "x"), when)
				assert.False(t, resolver.Selected("a", "y"), when)
				assert.True(t, resolver.Selected("c", "x"), when)
				assert.False(t, resolver.Selected("q", "x"), when)
				assert.Equal(t, "b", resolver.Target("a"), when)
				assert.Equal(t, "c", resolver.Target("c"), when)
				assert.Equal(t, "added", resolver.Target("added"), when)
				assert.Equal(t, want, resolver.Mapping(), when)
			}

			assertVerdicts("before any change")

			include[0], include[1], include[2] = "q.*", "a.y", "a.z"
			exclude[0] = "a.x"
			mapping["a"] = "changed"
			mapping["added"] = "elsewhere"

			assertVerdicts("after changing the inputs")

			returned := resolver.Mapping()
			returned["a"] = "changed"
			returned["added"] = "elsewhere"

			delete(returned, "a")

			assertVerdicts("after changing the returned mapping")
		})
	}
}

// A target namespace is measured as database, dot and collection name. An
// unmapped database is never refused: the source already holds the namespace.
func TestResolverCheckTargetNamespace(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{
		"a":    strings.Repeat("t", 30),
		"long": "s",
	})
	require.NoError(t, err)

	for _, tt := range []struct {
		name    string
		db      string
		coll    string
		limit   int
		wantErr string
	}{
		{
			name: "mapped, at the limit", db: "a", coll: strings.Repeat("c", 224),
			limit: sel.MaxNamespaceBytes,
		},
		{
			name: "mapped, a byte over the limit", db: "a", coll: strings.Repeat("c", 225),
			limit: sel.MaxNamespaceBytes,
			wantErr: fmt.Sprintf("invalid namespace mapping: "+
				"target namespace %q of source namespace %q is 256 bytes long, the limit is 255",
				strings.Repeat("t", 30)+"."+strings.Repeat("c", 225), "a."+strings.Repeat("c", 225)),
		},
		{
			name: "mapped, over the sharded limit only", db: "a", coll: strings.Repeat("c", 210),
			limit: sel.MaxShardedNamespaceBytes,
			wantErr: fmt.Sprintf("invalid namespace mapping: "+
				"target namespace %q of source namespace %q is 241 bytes long, the limit is 235",
				strings.Repeat("t", 30)+"."+strings.Repeat("c", 210), "a."+strings.Repeat("c", 210)),
		},
		{
			name: "mapped to a shorter name", db: "long", coll: strings.Repeat("c", 250),
			limit: sel.MaxNamespaceBytes,
		},
		{
			name: "unmapped, over the limit", db: "u", coll: strings.Repeat("c", 300),
			limit: sel.MaxNamespaceBytes,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := resolver.CheckTargetNamespace(tt.db, tt.coll, tt.limit)
			if tt.wantErr == "" {
				assert.NoError(t, err)

				return
			}

			assert.EqualError(t, err, tt.wantErr)
		})
	}
}

// admissionCases returns the rows [sel.NewResolver] must accept or refuse.
// [sel.RestoreResolver] must accept every row accepted here.
func admissionCases() []resolverCase { //nolint:maintidx // One flat case table, without logic to split.
	target63 := longName(63)
	target64 := longName(64)
	target32Runes := strings.Repeat("é", 32)

	return []resolverCase{
		// Accepted mappings
		{
			name:    "nil mapping",
			targets: map[string]string{"a": "a"},
		},
		{
			name:    "empty mapping",
			mapping: map[string]string{},
			targets: map[string]string{"a": "a"},
		},
		{
			name:    "one entry, no filter",
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b", "b": "b", "c": "c"},
		},
		{
			name:    "swap",
			mapping: map[string]string{"a": "b", "b": "a"},
			targets: map[string]string{"a": "b", "b": "a"},
		},
		{
			name:    "chain resolves one hop only",
			mapping: map[string]string{"a": "b", "b": "c"},
			targets: map[string]string{"a": "b", "b": "c", "c": "c"},
		},
		{
			name:    "identity entry",
			mapping: map[string]string{"a": "a"},
			targets: map[string]string{"a": "a"},
		},
		{
			name:    "identity entry beside a mapped one",
			mapping: map[string]string{"a": "a", "b": "c"},
			targets: map[string]string{"a": "a", "b": "c"},
		},
		{
			name:    "target of 63 bytes",
			mapping: map[string]string{"a": target63},
			targets: map[string]string{"a": target63},
		},
		{
			name:    "source of 63 bytes",
			mapping: map[string]string{target63: "b"},
			targets: map[string]string{target63: "b"},
		},
		{
			name:    "target lookup is case sensitive",
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"A": "A"},
		},
		{
			name:    "targets differing only by non-ASCII case",
			mapping: map[string]string{"a": "é", "c": "É"},
			targets: map[string]string{"a": "é", "c": "É"},
		},
		{
			name: "targets equal only under Unicode folding",
			// U+212A KELVIN SIGN folds to k and U+017F LATIN SMALL LETTER LONG S
			// folds to s under Unicode rules, not under ASCII ones.
			mapping: map[string]string{"a": "\u212Ax", "c": "kx", "d": "Sx", "e": "\u017Fx"},
			targets: map[string]string{"a": "\u212Ax", "c": "kx", "d": "Sx", "e": "\u017Fx"},
		},
		{
			name:    "target that only contains a reserved name",
			mapping: map[string]string{"a": "admin2", "b": "my_config"},
			targets: map[string]string{"a": "admin2", "b": "my_config"},
		},
		{
			name:    "source named like a reserved database",
			mapping: map[string]string{"admin": "b"},
			targets: map[string]string{"admin": "b"},
		},
		{
			name:    "target also selected as a source database",
			include: []string{"a.*", "b.*"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b", "b": "b"},
		},

		// Check 7: source key is one database name
		{
			name:    "empty source",
			mapping: map[string]string{"": "b"},
			wantErr: sourceDatabase("") + ": name is empty",
		},
		{
			name:    "source of 64 bytes",
			mapping: map[string]string{target64: "b"},
			wantErr: tooLong(sourceDatabase(target64), target64),
		},
		{
			name:    "source of 32 two-byte runes",
			mapping: map[string]string{target32Runes: "b"},
			wantErr: tooLong(sourceDatabase(target32Runes), target32Runes),
		},
		{
			name:    "source is a collection namespace",
			mapping: map[string]string{"a.orders": "b"},
			wantErr: forbiddenCharacter(sourceDatabase("a.orders"), '.'),
		},
		{
			name:    "source is a database wildcard",
			mapping: map[string]string{"a.*": "b"},
			wantErr: forbiddenCharacter(sourceDatabase("a.*"), '.'),
		},

		// Check 3: target is one database name
		{
			name:    "empty target",
			mapping: map[string]string{"a": ""},
			wantErr: targetDatabase("", "a") + ": name is empty",
		},
		{
			name:    "target of 64 bytes",
			mapping: map[string]string{"a": target64},
			wantErr: tooLong(targetDatabase(target64, "a"), target64),
		},
		{
			name:    "target of 32 two-byte runes",
			mapping: map[string]string{"a": target32Runes},
			wantErr: tooLong(targetDatabase(target32Runes, "a"), target32Runes),
		},
		{
			name:    "target is a collection namespace",
			mapping: map[string]string{"a": "b.orders"},
			wantErr: forbiddenCharacter(targetDatabase("b.orders", "a"), '.'),
		},

		// Check 2: reserved targets
		{
			name:    "target Admin",
			mapping: map[string]string{"a": "Admin"},
			wantErr: targetDatabase("Admin", "a") + ": name is reserved",
		},
		{
			name:    "target admin",
			mapping: map[string]string{"a": "admin"},
			wantErr: targetDatabase("admin", "a") + ": name is reserved",
		},
		{
			name:    "target CONFIG",
			mapping: map[string]string{"a": "CONFIG"},
			wantErr: targetDatabase("CONFIG", "a") + ": name is reserved",
		},
		{
			name:    "target locaL",
			mapping: map[string]string{"a": "locaL"},
			wantErr: targetDatabase("locaL", "a") + ": name is reserved",
		},
		{
			name:    "target is the PCSM database",
			mapping: map[string]string{"a": config.PCSMDatabase},
			wantErr: targetDatabase(config.PCSMDatabase, "a") + ": name is reserved",
		},
		{
			name:    "target is the PCSM database in another case",
			mapping: map[string]string{"a": strings.ToUpper(config.PCSMDatabase)},
			wantErr: targetDatabase(strings.ToUpper(config.PCSMDatabase), "a") + ": name is reserved",
		},
		{
			name:    "identity entry for a reserved database",
			mapping: map[string]string{"admin": "admin"},
			wantErr: targetDatabase("admin", "admin") + ": name is reserved",
		},

		// Check 1: one target per source
		{
			name:    "two sources, targets differing only by case",
			mapping: map[string]string{"a": "b", "c": "B"},
			wantErr: `source databases "a" and "c" resolve to target databases "b" and "B", ` +
				"which differ only in ASCII case",
		},
		{
			name:    "two sources, one target",
			mapping: map[string]string{"a": "b", "c": "b"},
			wantErr: `source databases "a" and "c" resolve to the same target database "b"`,
		},
		{
			name:    "identity entry and a mapped entry on one target",
			mapping: map[string]string{"a": "b", "b": "b"},
			wantErr: `source databases "a" and "b" resolve to the same target database "b"`,
		},

		// Check 5: the filter selects the source database
		{
			name:    "include another database",
			include: []string{"q.*"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "the only included collection is excluded",
			include: []string{"a.x"},
			exclude: []string{"a.x"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "exclude the whole database",
			exclude: []string{"a.*"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "include and exclude the whole database",
			include: []string{"a.*"},
			exclude: []string{"a.*"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "included collections, whole database excluded",
			include: []string{"a.x", "a.y"},
			exclude: []string{"a.*"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "bare include, bare exclude",
			include: []string{"a"},
			exclude: []string{"a"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "identity entry for an unselected database",
			include: []string{"q.*"},
			mapping: map[string]string{"a": "a"},
			wantErr: notSelected("a"),
		},
		{
			name:    "filter names the target, not the source",
			include: []string{"b.*"},
			mapping: map[string]string{"a": "b"},
			wantErr: notSelected("a"),
		},
		{
			name:    "exclude one collection only",
			exclude: []string{"a.x"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "bare include",
			include: []string{"a"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "bare exclude without include",
			exclude: []string{"a"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "include the whole database",
			include: []string{"a.*"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "include one collection",
			include: []string{"a.x"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "one of two included collections is excluded",
			include: []string{"a.x", "a.y"},
			exclude: []string{"a.x"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "include the whole database, exclude one collection",
			include: []string{"a.*"},
			exclude: []string{"a.x"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},
		{
			name:    "exclude another database",
			exclude: []string{"q.*"},
			mapping: map[string]string{"a": "b"},
			targets: map[string]string{"a": "b"},
		},

		// Order: checks 7, 3, 2, 1, 5, each over the source keys in sorted
		// order, the first failure returned.
		{
			name:    "order: check 7 visits source keys sorted",
			mapping: map[string]string{"b.x": "t", "a.x": "u"},
			wantErr: forbiddenCharacter(sourceDatabase("a.x"), '.'),
		},
		{
			name:    "order: check 7 before check 3 on one entry",
			mapping: map[string]string{"a.x": "t/u"},
			wantErr: forbiddenCharacter(sourceDatabase("a.x"), '.'),
		},
		{
			name:    "order: check 7 on a later key before check 3 on an earlier one",
			mapping: map[string]string{"a": "t/u", "b.x": "t"},
			wantErr: forbiddenCharacter(sourceDatabase("b.x"), '.'),
		},
		{
			name:    "order: check 3 visits source keys sorted",
			mapping: map[string]string{"b": "t/u", "a": "v/w"},
			wantErr: forbiddenCharacter(targetDatabase("v/w", "a"), '/'),
		},
		{
			name:    "order: check 3 on a later key before check 2 on an earlier one",
			mapping: map[string]string{"a": "admin", "b": "t/u"},
			wantErr: forbiddenCharacter(targetDatabase("t/u", "b"), '/'),
		},
		{
			name:    "order: check 2 before check 1",
			mapping: map[string]string{"a": "admin", "b": "Admin"},
			wantErr: targetDatabase("admin", "a") + ": name is reserved",
		},
		{
			name:    "order: check 2 on a later key before check 1 on earlier ones",
			mapping: map[string]string{"a": "t", "b": "T", "c": "local"},
			wantErr: targetDatabase("local", "c") + ": name is reserved",
		},
		{
			name:    "order: check 1 before check 5",
			include: []string{"q.*"},
			mapping: map[string]string{"a": "t", "b": "T"},
			wantErr: `source databases "a" and "b" resolve to target databases "t" and "T", ` +
				"which differ only in ASCII case",
		},
		{
			name:    "order: check 1 names the two lowest source keys",
			mapping: map[string]string{"c": "t", "b": "t", "a": "t"},
			wantErr: `source databases "a" and "b" resolve to the same target database "t"`,
		},
		{
			name:    "order: check 5 visits source keys sorted",
			include: []string{"q.*"},
			mapping: map[string]string{"b": "t", "a": "u"},
			wantErr: notSelected("a"),
		},
		{
			name:    "order: check 5 skips selected source keys",
			include: []string{"a.*"},
			mapping: map[string]string{"a": "t", "b": "u"},
			wantErr: notSelected("b"),
		},
	}
}

func notSelected(source string) string {
	return fmt.Sprintf("source database %q is not selected by the namespace filter", source)
}

// assertResolverCase builds a resolver for tt and checks the row's outcome.
func assertResolverCase(t *testing.T, build resolverConstructor, prefix string, tt resolverCase) {
	t.Helper()

	resolver, err := build(tt.include, tt.exclude, tt.mapping)

	if tt.wantErr != "" {
		require.EqualError(t, err, prefix+tt.wantErr)
		assert.Equal(t, sel.Resolver{}, resolver, "a refused mapping must not return a usable resolver")

		return
	}

	require.NoError(t, err)

	for source, target := range tt.targets {
		assert.Equal(t, target, resolver.Target(source), "Target(%q)", source)
	}

	if len(tt.mapping) == 0 {
		assert.Nil(t, resolver.Mapping())
	} else {
		assert.Equal(t, tt.mapping, resolver.Mapping())
	}

	// A mapping never changes which namespaces a migration selects.
	filter := sel.MakeFilter(tt.include, tt.exclude)

	for _, db := range []string{"a", "b", "c", "q"} {
		for _, coll := range []string{"", "x", "y", "z"} {
			assert.Equal(t, filter(db, coll), resolver.Selected(db, coll), "Selected(%q, %q)", db, coll)
		}
	}
}

// admissionCharacterCases: a source key may hold the five platform characters,
// a target may not, and neither may hold an asterisk.
func admissionCharacterCases() []resolverCase {
	return characterCases(portableForbidden+"*", portableForbidden+"*"+platformForbidden)
}

func longName(n int) string {
	return strings.Repeat("d", n)
}

func forbiddenCharacter(kind string, ch rune) string {
	return fmt.Sprintf("%s: name contains forbidden character %q", kind, ch)
}

func targetDatabase(target, source string) string {
	return fmt.Sprintf("target database %q of source database %q", target, source)
}

func sourceDatabase(name string) string {
	return fmt.Sprintf("source database %q", name)
}

func tooLong(kind, name string) string {
	return fmt.Sprintf("%s: name is %d bytes long, the limit is 63", kind, len(name))
}

// characterCases returns two rows for every character a mapping rule names:
// one with the character in the source key and one with it in the target.
// A row is refused when its character is in the list given for its side.
func characterCases(sourceForbidden, targetForbidden string) []resolverCase {
	named := portableForbidden + "*" + platformForbidden
	cases := make([]resolverCase, 0, 2*len(named))

	for _, ch := range named {
		source := "a" + string(ch) + "b"
		target := "x" + string(ch) + "y"

		sourceCase := resolverCase{
			name:    fmt.Sprintf("source with %q", ch),
			mapping: map[string]string{source: "t"},
			targets: map[string]string{source: "t"},
		}
		if strings.ContainsRune(sourceForbidden, ch) {
			sourceCase.targets = nil
			sourceCase.wantErr = forbiddenCharacter(sourceDatabase(source), ch)
		}

		targetCase := resolverCase{
			name:    fmt.Sprintf("target with %q", ch),
			mapping: map[string]string{"s": target},
			targets: map[string]string{"s": target},
		}
		if strings.ContainsRune(targetForbidden, ch) {
			targetCase.targets = nil
			targetCase.wantErr = forbiddenCharacter(targetDatabase(target, "s"), ch)
		}

		cases = append(cases, sourceCase, targetCase)
	}

	return cases
}
