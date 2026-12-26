package sel

import (
	"slices"
	"strings"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// NSFilter reports whether the namespace filter selects a source namespace.
type NSFilter func(db, coll string) bool

func AllowAllFilter(string, string) bool {
	return true
}

func MakeFilter(include, exclude []string) NSFilter {
	if len(include) == 0 && len(exclude) == 0 {
		return AllowAllFilter
	}

	includeFilter := doMakeFilter(include)
	excludeFilter := doMakeFilter(exclude)

	logFilter(include, exclude)

	return func(db, coll string) bool {
		return selects(includeFilter, excludeFilter, db, coll)
	}
}

// selects reports whether the compiled include and exclude lists select the
// namespace. Empty lists select everything.
func selects(include, exclude filterMap, db, coll string) bool {
	// Exclusion takes precedence - if explicitly excluded, deny immediately.
	if exclude.Has(db, coll) {
		return false
	}

	// If include filter exists, use whitelist logic (deny by default).
	if len(include) > 0 {
		return include.Has(db, coll)
	}

	// No include filter (exclude-only or no filters).
	// Allow by default since exclusions are already handled above.

	return true
}

type filterMap map[string][]string

func (f filterMap) Has(db, coll string) bool {
	list, ok := f[db]
	if !ok {
		return false // the database is not listed
	}

	if len(list) == 0 {
		return true // all namespaces of the database match
	}

	return slices.Contains(list, coll) // only if explicitly listed
}

func doMakeFilter(filter []string) filterMap {
	// Keys are database names; values list matching collections.
	// An empty or nil list matches every namespace in the database.
	filterMap := make(map[string][]string)

	for _, filter := range filter {
		db, coll, _ := strings.Cut(filter, ".")

		l, ok := filterMap[db]
		if ok && len(l) == 0 {
			// All namespaces of the database already match.
			continue
		}

		if coll == "*" {
			// Match all namespaces of this database.
			filterMap[db] = nil

			continue
		}

		filterMap[db] = append(filterMap[db], coll)
	}

	return filterMap
}

func logFilter(include, exclude []string) {
	lg := log.New("filter")

	lg.Infof("Include filter: %v", strings.Join(include, ", "))
	lg.Infof("Exclude filter: %v", strings.Join(exclude, ", "))
}
