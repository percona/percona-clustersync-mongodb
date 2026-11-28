package authsync

import (
	"bytes"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

// roleRef names a role the way users and roles reference it.
type roleRef struct {
	Role string `bson:"role"`
	DB   string `bson:"db"`
}

func (r roleRef) id() string {
	return r.DB + "." + r.Role
}

// user is one admin.system.users document. raw is the document as stored:
// it carries the credential hashes and the userId, and is what the target
// receives, byte for byte.
type user struct {
	id    string
	db    string
	name  string
	roles []roleRef
	raw   bson.Raw
	// identity is the userId the server assigned when it created the user. A
	// copy keeps it; a user created separately, even with the same name, has
	// another one.
	identity userIdentity
}

// userIdentity is a userId in comparable form: its binary subtype followed
// by its bytes. Empty when the user has none, and then it matches nothing.
type userIdentity string

func identityOf(v bson.RawValue) userIdentity {
	subtype, data, ok := v.BinaryOK()
	if !ok || len(data) == 0 {
		return ""
	}

	return userIdentity(append([]byte{subtype}, data...))
}

// binary returns the userId, or nil when there is none.
func (u userIdentity) binary() *bson.Binary {
	if u == "" {
		return nil
	}

	return &bson.Binary{Subtype: u[0], Data: []byte(u[1:])}
}

func identityOfBinary(b *bson.Binary) userIdentity {
	if b == nil || len(b.Data) == 0 {
		return ""
	}

	return userIdentity(append([]byte{b.Subtype}, b.Data...))
}

// role is one user-defined role, read from admin.system.roles on the source
// or from rolesInfo on the target. The two report authenticationRestrictions
// in different shapes; parseRole normalizes them, and canon makes the rest
// of the definition comparable across both.
type role struct {
	id           string
	db           string
	name         string
	privileges   []bson.RawValue
	roles        []roleRef
	restrictions []bson.RawValue
	canon        string
}

type userDoc struct {
	ID    any       `bson:"_id"`
	User  string    `bson:"user"`
	DB    string    `bson:"db"`
	Roles []roleRef `bson:"roles"`
}

func parseUser(raw bson.Raw) (*user, error) {
	var doc userDoc

	err := bson.Unmarshal(raw, &doc)
	if err != nil {
		return nil, errors.Wrap(err, "decode user")
	}

	id, ok := doc.ID.(string)
	if !ok || doc.User == "" || doc.DB == "" {
		return nil, errors.Errorf("unexpected user document: _id=%v user=%q db=%q", doc.ID, doc.User, doc.DB)
	}

	userID, _ := raw.LookupErr("userId")

	return &user{
		id:       id,
		db:       doc.DB,
		name:     doc.User,
		roles:    doc.Roles,
		raw:      raw,
		identity: identityOf(userID),
	}, nil
}

type roleDoc struct {
	ID           any             `bson:"_id"`
	Role         string          `bson:"role"`
	DB           string          `bson:"db"`
	Privileges   []bson.RawValue `bson:"privileges"`
	Roles        []roleRef       `bson:"roles"`
	Restrictions []bson.RawValue `bson:"authenticationRestrictions"`
}

func parseRole(raw bson.Raw) (*role, error) {
	var doc roleDoc

	err := bson.Unmarshal(raw, &doc)
	if err != nil {
		return nil, errors.Wrap(err, "decode role")
	}

	if doc.Role == "" || doc.DB == "" {
		return nil, errors.Errorf("unexpected role document: _id=%v role=%q db=%q", doc.ID, doc.Role, doc.DB)
	}

	r := &role{
		id:           roleRef{Role: doc.Role, DB: doc.DB}.id(),
		db:           doc.DB,
		name:         doc.Role,
		privileges:   doc.Privileges,
		roles:        doc.Roles,
		restrictions: flattenRestrictions(doc.Restrictions),
	}
	r.canon = canonicalRole(r)

	return r, nil
}

// flattenRestrictions returns the restriction documents of a role.
// admin.system.roles stores them as a list of documents; rolesInfo wraps
// that list in another array.
func flattenRestrictions(vals []bson.RawValue) []bson.RawValue {
	out := make([]bson.RawValue, 0, len(vals))

	for _, v := range vals {
		if v.Type != bson.TypeArray {
			out = append(out, v)

			continue
		}

		inner, err := v.Array().Values()
		if err != nil {
			out = append(out, v)

			continue
		}

		out = append(out, inner...)
	}

	return out
}

// canonicalRole renders the part of a role definition that the target must
// match: privileges, inherited roles, and authentication restrictions. The
// order of privileges, of actions within a privilege, and of inherited roles
// carries no meaning, and servers normalize it differently, so it is sorted.
// Privileges on the same resource are merged, as the server does.
func canonicalRole(r *role) string {
	actionsByResource := make(map[string]map[string]struct{})

	for _, p := range r.privileges {
		resource, actions := splitPrivilege(p)

		set, ok := actionsByResource[resource]
		if !ok {
			set = make(map[string]struct{})
			actionsByResource[resource] = set
		}

		for _, a := range actions {
			set[a] = struct{}{}
		}
	}

	privileges := make([]string, 0, len(actionsByResource))
	for resource, set := range actionsByResource {
		actions := make([]string, 0, len(set))
		for a := range set {
			actions = append(actions, a)
		}

		slices.Sort(actions)
		privileges = append(privileges, resource+"="+strings.Join(actions, ","))
	}

	slices.Sort(privileges)

	inherited := make([]string, 0, len(r.roles))
	for _, ref := range r.roles {
		inherited = append(inherited, ref.id())
	}

	slices.Sort(inherited)
	inherited = slices.Compact(inherited)

	restrictions := make([]string, 0, len(r.restrictions))
	for _, v := range r.restrictions {
		restrictions = append(restrictions, canonicalValue(v))
	}

	slices.Sort(restrictions)

	var sb strings.Builder

	sb.WriteString("privileges:")
	sb.WriteString(strings.Join(privileges, ";"))
	sb.WriteString("\nroles:")
	sb.WriteString(strings.Join(inherited, ","))
	sb.WriteString("\nrestrictions:")
	sb.WriteString(strings.Join(restrictions, ";"))

	return sb.String()
}

// splitPrivilege returns the canonical resource and the actions of one
// privilege. A malformed privilege is rendered whole, so it still compares.
func splitPrivilege(v bson.RawValue) (string, []string) {
	doc, ok := v.DocumentOK()
	if !ok {
		return canonicalValue(v), nil
	}

	resource, err := doc.LookupErr("resource")
	if err != nil {
		return canonicalValue(v), nil
	}

	var actions []string

	actionsVal, err := doc.LookupErr("actions")
	if err == nil {
		vals, err := actionsVal.Array().Values()
		if err == nil {
			for _, a := range vals {
				s, ok := a.StringValueOK()
				if ok {
					actions = append(actions, s)
				}
			}
		}
	}

	return canonicalValue(resource), actions
}

// canonicalValue renders v as extended JSON with document keys sorted, so two
// documents that differ only in field order render the same. Array order is
// kept.
func canonicalValue(v bson.RawValue) string {
	switch v.Type { //nolint:exhaustive // every other type renders as itself
	case bson.TypeEmbeddedDocument:
		elems, err := v.Document().Elements()
		if err != nil {
			return v.String()
		}

		slices.SortFunc(elems, func(a, b bson.RawElement) int {
			return strings.Compare(a.Key(), b.Key())
		})

		parts := make([]string, 0, len(elems))
		for _, e := range elems {
			parts = append(parts, `"`+e.Key()+`":`+canonicalValue(e.Value()))
		}

		return "{" + strings.Join(parts, ",") + "}"

	case bson.TypeArray:
		vals, err := v.Array().Values()
		if err != nil {
			return v.String()
		}

		parts := make([]string, 0, len(vals))
		for _, e := range vals {
			parts = append(parts, canonicalValue(e))
		}

		return "[" + strings.Join(parts, ",") + "]"

	default:
		return v.String()
	}
}

// sameUser reports whether the target user document already matches the
// source one. The target copy is written from the source bytes, so equal
// bytes is the common case; field order is ignored otherwise.
func sameUser(src, tgt *user) bool {
	if bytes.Equal(src.raw, tgt.raw) {
		return true
	}

	return canonicalValue(docValue(src.raw)) == canonicalValue(docValue(tgt.raw))
}

// sameIdentity reports whether the target user is a copy of the source user,
// written by PCSM or restored from the source: both have the userId the
// source server assigned. A user without a userId has no provable identity.
func sameIdentity(src, tgt *user) bool {
	return src.identity != "" && src.identity == tgt.identity
}

func docValue(doc bson.Raw) bson.RawValue {
	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}
}
