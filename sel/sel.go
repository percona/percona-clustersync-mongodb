package sel

import (
	"slices"
	"strings"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// NSFilter returns true if a namespace is allowed.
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

func logFilter(include, exclude []string) {
	lg := log.New("filter")

	lg.Infof("Include filter: %v", strings.Join(include, ", "))
	lg.Infof("Exclude filter: %v", strings.Join(exclude, ", "))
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
		return false // the db is not included
	}

	if len(list) == 0 {
		return true // all namespaces of the database are included
	}

	return slices.Contains(list, coll) // only if explcitly listed
}

func doMakeFilter(filter []string) filterMap {
	// keys are database names. values are list collections that belong to the db.
	// if a key contains empty/nil, whole db is included (all its collections).
	filterMap := make(map[string][]string)

	for _, filter := range filter {
		db, coll, _ := strings.Cut(filter, ".")

		l, ok := filterMap[db]
		if ok && len(l) == 0 {
			// all namespaces of the database is allowed
			continue
		}

		if coll == "*" {
			// set key as allow all
			filterMap[db] = nil

			continue
		}

		filterMap[db] = append(filterMap[db], coll)
	}

	return filterMap
}
