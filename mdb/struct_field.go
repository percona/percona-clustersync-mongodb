package mdb

import (
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

// DecodeStringMap reads stored as a document of strings, element by element.
// An absent value, the zero [bson.RawValue] a raw struct field keeps when its
// key is missing, is a nil map; a document is a map that is never nil.
// Anything else is an error: a value that is not a document (null included),
// an entry whose value is not a BSON string, and a key stored more than once.
//
// Stored migration state is read this way because of what the driver (v2.8.2, its
// map and string codecs) does when it decodes into a Go map of strings. It
// reads a null or undefined value as a nil map. It reads an entry as a string
// when that is a symbol, a binary of the generic or the old binary subtype,
// or null or undefined, the last two as the empty string, and fails on a
// binary of any other subtype. It keeps the last of a key stored more than
// once. The caller names the field.
func DecodeStringMap(stored bson.RawValue) (map[string]string, error) {
	if stored.IsZero() {
		return nil, nil //nolint:nilnil // An absent field is no map, not an error.
	}

	doc, ok := stored.DocumentOK()
	if !ok {
		return nil, errors.New("not a document")
	}

	elems, err := doc.Elements()
	if err != nil {
		return nil, errors.Wrap(err, "read entries")
	}

	entries := make(map[string]string, len(elems))

	for _, elem := range elems {
		value, ok := elem.Value().StringValueOK()
		if !ok {
			return nil, errors.Errorf("entry %q is not a string", elem.Key())
		}

		if _, ok := entries[elem.Key()]; ok {
			return nil, errors.Errorf("entry %q is repeated", elem.Key())
		}

		entries[elem.Key()] = value
	}

	return entries, nil
}

// RepeatedStructField returns the first of fields that the driver decodes
// more than one element of doc into, or "" when it decodes at most one into
// each. fields are keys of the struct doc is decoded into, as their bson tags
// spell them.
//
// The driver's struct decoder looks an element's key up among the struct's
// keys as stored and, when that finds nothing, once more in lowercase. A
// lowercase key such as "catalog" is therefore also read from "Catalog" or
// "CATALOG", and the value stored last replaces the earlier one. A key with
// an uppercase letter is read from its exact spelling only. The scan resolves
// a key the same way, over fields: it is exact while no other key of the
// struct differs from one of fields by case alone.
func RepeatedStructField(doc bson.Raw, fields ...string) (string, error) {
	elems, err := doc.Elements()
	if err != nil {
		return "", err //nolint:wrapcheck // The caller names the document that failed to parse.
	}

	seen := make(map[string]struct{}, len(fields))

	for _, elem := range elems {
		field, ok := structField(elem.Key(), fields)
		if !ok {
			continue
		}

		if _, ok := seen[field]; ok {
			return field, nil
		}

		seen[field] = struct{}{}
	}

	return "", nil
}

// structField returns the one of fields the driver decodes an element stored
// under key into.
func structField(key string, fields []string) (string, bool) {
	if slices.Contains(fields, key) {
		return key, true
	}

	if lower := strings.ToLower(key); slices.Contains(fields, lower) {
		return lower, true
	}

	return "", false
}
