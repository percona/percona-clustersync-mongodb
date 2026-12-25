package mdb

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

type ServerVersion [4]uint8

func (v ServerVersion) Major() int {
	return int(v[0])
}

func (v ServerVersion) Minor() int {
	return int(v[1])
}

func (v ServerVersion) Patch() int {
	return int(v[2])
}

func (v ServerVersion) Build() int {
	return int(v[3])
}

func (v ServerVersion) IsPSMDB() bool {
	return v.Build() != 0
}

func (v ServerVersion) String() string {
	if v[3] == 0 {
		return fmt.Sprintf("%d.%d.%d", v[0], v[1], v[2])
	}

	return fmt.Sprintf("%d.%d.%d-%d", v[0], v[1], v[2], v[3])
}

func (v ServerVersion) FullString() string {
	if v[3] == 0 {
		return fmt.Sprintf("MongoDB %d.%d.%d", v[0], v[1], v[2])
	}

	return fmt.Sprintf("Percona Server for MongoDB %d.%d.%d-%d", v[0], v[1], v[2], v[3])
}

func Version(ctx context.Context, m *mongo.Client) (ServerVersion, error) {
	raw, err := RunWithRetryVal(ctx, func(ctx context.Context) (bson.Raw, error) {
		return m.Database("admin").RunCommand(ctx, bson.D{{"buildInfo", 1}}).Raw()
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return ServerVersion{}, errors.Wrap(err, "$buildInfo")
	}

	return parseServerVersion(raw.Lookup("version").StringValue())
}

// coreVersionParts is the number of parts of MAJOR.MINOR.PATCH.
const coreVersionParts = 3

type InvalidVersionError struct {
	value string
}

func (e InvalidVersionError) Error() string {
	return "invalid version: " + e.value
}

// parseServerVersion parses buildInfo version into ServerVersion.
// Acceptable pattern: MAJOR.MINOR.PATCH[-BUILD].
// If BUILD cannot be parsed as a uint8, the suffix is discarded.
func parseServerVersion(s string) (ServerVersion, error) {
	var version ServerVersion

	server, build, hasBuildVersion := strings.Cut(s, "-")
	parts := strings.SplitN(server, ".", coreVersionParts)

	if len(parts) != coreVersionParts {
		return version, InvalidVersionError{s}
	}

	for i, p := range parts {
		n, ok := parseVersionPart(p)
		if !ok {
			return version, InvalidVersionError{s}
		}

		version[i] = n
	}

	if hasBuildVersion {
		n, ok := parseVersionPart(build)
		if ok {
			version[3] = n
		}
	}

	return version, nil
}

func parseVersionPart(s string) (uint8, bool) {
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > math.MaxUint8 {
		return 0, false
	}

	return uint8(n), true
}

var ErrDowngrade = errors.New("downgrade not supported")

// CheckVersionCompat validates source and target MongoDB major versions.
// Returns ErrDowngrade if source major > target major (downgrade).
// Returns true if source major < target major (a lower-to-higher migration).
func CheckVersionCompat(source, target ServerVersion) (bool, error) {
	if source.Major() > target.Major() {
		return false, errors.Wrapf(ErrDowngrade, "source %s > target %s", source, target)
	}

	return source.Major() < target.Major(), nil
}

// FCV is a featureCompatibilityVersion value (MAJOR.MINOR).
type FCV struct {
	Major int
	Minor int
}

func (f FCV) String() string {
	return fmt.Sprintf("%d.%d", f.Major, f.Minor)
}

// Compare returns -1, 0 or 1 if f is lower than, equal to or higher than other.
// Components are compared numerically, so 8.10 is higher than 8.2.
func (f FCV) Compare(other FCV) int {
	if f.Major != other.Major {
		if f.Major < other.Major {
			return -1
		}

		return 1
	}

	switch {
	case f.Minor < other.Minor:
		return -1
	case f.Minor > other.Minor:
		return 1
	default:
		return 0
	}
}

// InvalidFCVError is returned when the featureCompatibilityVersion value
// cannot be parsed.
type InvalidFCVError struct {
	value string
}

func (e InvalidFCVError) Error() string {
	return "invalid featureCompatibilityVersion: " + e.value
}

// FCVTransitionError is returned when the deployment is in the middle of an FCV
// upgrade or downgrade, so its effective FCV is not settled.
type FCVTransitionError struct {
	Version  string
	Target   string
	Previous string
}

func (e FCVTransitionError) Error() string {
	msg := "featureCompatibilityVersion change in progress (version " + e.Version
	if e.Target != "" {
		msg += ", targetVersion " + e.Target
	}

	if e.Previous != "" {
		msg += ", previousVersion " + e.Previous
	}

	return msg + "); complete the FCV change before restarting PCSM; " +
		"if setFeatureCompatibilityVersion failed, resolve its error and rerun it"
}

// GetFCV returns the featureCompatibilityVersion of the deployment.
// Returns FCVTransitionError while an FCV upgrade or downgrade is in progress.
//
// mongos has no FCV of its own, so its getParameter value is not the cluster's
// (and 8.3+ removes it). For mongos the FCV document is read from
// admin.system.version, which mongos routes to the config server.
func GetFCV(ctx context.Context, m *mongo.Client, isMongos bool) (FCV, error) {
	if isMongos {
		return fcvFromSystemVersion(ctx, m)
	}

	raw, err := RunWithRetryVal(ctx, func(ctx context.Context) (bson.Raw, error) {
		return m.Database("admin").RunCommand(ctx, bson.D{
			{"getParameter", 1},
			{"featureCompatibilityVersion", 1},
		}).Raw()
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return FCV{}, errors.Wrap(err, "getParameter featureCompatibilityVersion")
	}

	return fcvFromRaw(raw)
}

// fcvFromSystemVersion reads the FCV document from admin.system.version.
func fcvFromSystemVersion(ctx context.Context, m *mongo.Client) (FCV, error) {
	doc, err := RunWithRetryVal(ctx, func(ctx context.Context) (bson.Raw, error) {
		return m.Database("admin").Collection("system.version").
			FindOne(ctx, bson.D{{"_id", "featureCompatibilityVersion"}}).Raw()
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return FCV{}, errors.Wrap(err, "read featureCompatibilityVersion from admin.system.version")
	}

	return fcvFromDoc(doc)
}

// fcvFromRaw extracts the FCV from a getParameter response.
func fcvFromRaw(raw bson.Raw) (FCV, error) {
	val, err := raw.LookupErr("featureCompatibilityVersion")
	if err != nil {
		return FCV{}, errors.Wrap(err, "lookup featureCompatibilityVersion")
	}

	// 4.4+ returns a document {version: "X.Y"}; older servers return a string.
	s, ok := val.StringValueOK()
	if ok {
		return parseFCV(s)
	}

	doc, ok := val.DocumentOK()
	if !ok {
		return FCV{}, InvalidFCVError{val.String()}
	}

	return fcvFromDoc(doc)
}

// FCVDowngradeError is returned when the source FCV is higher than the target FCV.
type FCVDowngradeError struct {
	Source FCV
	Target FCV
}

func (e FCVDowngradeError) Error() string {
	return fmt.Sprintf("source FCV %s is higher than target FCV %s; a migration between them is not supported",
		e.Source, e.Target)
}

// CheckFCVCompat validates source and target featureCompatibilityVersion.
// Returns FCVDowngradeError if source FCV > target FCV.
func CheckFCVCompat(source, target FCV) error {
	if source.Compare(target) > 0 {
		return FCVDowngradeError{Source: source, Target: target}
	}

	return nil
}

// clientBulkWriteMajor is the first major version with the bulkWrite command.
const clientBulkWriteMajor = 8

type Support ServerVersion

func (s Support) ClientBulkWrite() bool {
	return ServerVersion(s).Major() >= clientBulkWriteMajor
}

// fcvFromDoc extracts the FCV from a {version, targetVersion?, previousVersion?}
// document, rejecting one that describes a transition in progress.
func fcvFromDoc(doc bson.Raw) (FCV, error) {
	s, ok := doc.Lookup("version").StringValueOK()
	if !ok {
		return FCV{}, InvalidFCVError{doc.String()}
	}

	target, err := optionalFCVField(doc, "targetVersion")
	if err != nil {
		return FCV{}, err
	}

	previous, err := optionalFCVField(doc, "previousVersion")
	if err != nil {
		return FCV{}, err
	}

	if target != "" || previous != "" {
		return FCV{}, FCVTransitionError{Version: s, Target: target, Previous: previous}
	}

	return parseFCV(s)
}

// optionalFCVField returns the value of a transition field of the FCV document,
// or "" when the field is absent. A present field must be a nonempty string,
// so a malformed document is never mistaken for a settled FCV.
func optionalFCVField(doc bson.Raw, key string) (string, error) {
	val := doc.Lookup(key)
	if val.IsZero() {
		return "", nil
	}

	s, ok := val.StringValueOK()
	if !ok || s == "" {
		return "", InvalidFCVError{doc.String()}
	}

	return s, nil
}

// parseFCV parses a featureCompatibilityVersion string. Acceptable pattern: MAJOR.MINOR.
func parseFCV(s string) (FCV, error) {
	majorStr, minorStr, ok := strings.Cut(s, ".")
	if !ok {
		return FCV{}, InvalidFCVError{s}
	}

	major, err := strconv.Atoi(majorStr)
	if err != nil || major < 0 {
		return FCV{}, InvalidFCVError{s}
	}

	minor, err := strconv.Atoi(minorStr)
	if err != nil || minor < 0 {
		return FCV{}, InvalidFCVError{s}
	}

	return FCV{Major: major, Minor: minor}, nil
}
