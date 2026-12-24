// Package ha provides ACTIVE/STANDBY high availability for PCSM migrations.
// Multiple PCSM instances connect to the same target and compete for one
// MongoDB-backed lease. The lease loop reports the holding each attempt
// established to one observer, which opens and ends tenures and derives the
// advertised role. Holding the lease alone does not mean a tenure is open.
// The lease term is stamped on checkpoint writes as a fencing token: a checkpoint
// fenced at a newer lease term rejects writes under older lease terms, whatever the lease says
// at that moment. Data writes are not fenced: cancellation contains them, and
// a command already on the wire may still apply.
package ha

import (
	"time"
)

// Role is the HA role of a PCSM instance within a PCSM group.
type Role string

// LeaseTerm is the monotonic lease term. It grows across acquisitions and doubles as
// the fencing token stamped into checkpoint writes.
type LeaseTerm int64

const (
	// RoleActive indicates the instance has an open tenure, including while restoring or idle.
	RoleActive Role = "ACTIVE"
	// RoleStandby indicates the instance has no open tenure and can become ACTIVE in a PCSM failover.
	RoleStandby Role = "STANDBY"
)

// LeaseID is the fixed _id of the single lease document in the lease collection.
const LeaseID = "lease"

// BSON field names referenced queries.
const (
	fieldGroup         = "group"
	fieldInstanceID    = "instanceId"
	fieldTerm          = "term"
	fieldExpiresAt     = "expiresAt"
	fieldElectionDate  = "electionDate"
	fieldLastHeartbeat = "lastHeartbeat"
)

// MongoDB aggregation variables/operators used in update pipelines.
const (
	// aggNow is the server-side current time, which keeps lease and heartbeat
	// comparisons independent of client clocks.
	aggNow    = "$$NOW"
	aggIfNull = "$ifNull"
	aggAdd    = "$add"
	aggMax    = "$max"
)

// InstanceInfo is the per-instance liveness/identity document in the instances
// collection. Role and Term are informational; the lease document is the
// source of truth for election state.
// Group, Host, Port, PCSMVersion and StartedAt describe the instance for
// discovery and diagnostics; they do not grant the lease or fence writes.
// LastHeartbeat determines instance liveness, not lease holding.
type InstanceInfo struct {
	InstanceID    string    `bson:"_id"`
	Group         string    `bson:"group"`
	Host          string    `bson:"host"`
	Port          int       `bson:"port"`
	Role          Role      `bson:"role"`
	Term          LeaseTerm `bson:"term"`
	PCSMVersion   string    `bson:"pcsmVersion"`
	StartedAt     time.Time `bson:"startedAt"`
	LastHeartbeat time.Time `bson:"lastHeartbeat"`
}

// Lease is the single lease document used for election. Its lease term orders
// checkpoint fences and writes. The holder renews ExpiresAt on a timer;
// another instance may acquire the lease once ExpiresAt has passed (per the server clock).
// InstanceID is checked when renewing or releasing the lease, unlike the
// diagnostic instanceId in a checkpoint. Group is an advisory label, not an
// election boundary: all instances using this lease document compete together.
// ElectionDate records acquisition time for diagnostics; ExpiresAt, not
// ElectionDate, determines whether another instance may acquire the lease.
type Lease struct {
	ID           string    `bson:"_id"`
	Group        string    `bson:"group"`
	Term         LeaseTerm `bson:"term"`
	InstanceID   string    `bson:"instanceId"`
	ElectionDate time.Time `bson:"electionDate"`
	ExpiresAt    time.Time `bson:"expiresAt"`
}
