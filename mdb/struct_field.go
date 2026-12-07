package mdb

import (
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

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
