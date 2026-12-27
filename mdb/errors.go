package mdb

import (
	"context"
	"net"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

func IsIndexNotFound(err error) bool {
	return isMongoCommandError(err, "IndexNotFound")
}

func IsIndexOptionsConflict(err error) bool {
	return isMongoCommandError(err, "IndexOptionsConflict")
}

func IsNamespaceNotFound(err error) bool {
	return isMongoCommandError(err, "NamespaceNotFound")
}

// IsInvalidOptions checks if an error is an invalid options error (e.g. collMod on
// a non-existent or incompatible collection).
func IsInvalidOptions(err error) bool {
	return isMongoCommandError(err, "InvalidOptions")
}

func IsNamespaceExists(err error) bool {
	return isMongoCommandError(err, "NamespaceExists")
}

// IsCollectionUUIDMismatch reports CollectionUUIDMismatch (361): a command
// guarded by a collection UUID met no collection with that UUID under the
// name, the name being absent included.
func IsCollectionUUIDMismatch(err error) bool {
	return isMongoCommandError(err, "CollectionUUIDMismatch")
}

// IsCommandNotSupportedOnView reports CommandNotSupportedOnView (166), which a
// 6.0 mongos returns for a rename onto a view where a replica set answers
// NamespaceExists.
func IsCommandNotSupportedOnView(err error) bool {
	return isMongoCommandError(err, "CommandNotSupportedOnView")
}

func IsCollectionDropped(err error) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Name == "QueryPlanKilled" {
		return strings.Contains(cmdErr.Message, "collection dropped") ||
			strings.Contains(cmdErr.Message, "index '_id_' dropped")
	}

	return false
}

func IsCollectionRenamed(err error) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Name == "QueryPlanKilled" {
		return strings.Contains(cmdErr.Message, "collection renamed")
	}

	return false
}

func IsChangeStreamHistoryLost(err error) bool {
	return isMongoCommandError(err, "ChangeStreamHistoryLost")
}

func IsCappedPositionLost(err error) bool {
	return isMongoCommandError(err, "CappedPositionLost")
}

// IsChangeStreamFatal reports ChangeStreamFatalError (280): the server cannot
// continue or resume the stream, for example from a resume token of another
// deployment.
func IsChangeStreamFatal(err error) bool {
	return isMongoCommandError(err, "ChangeStreamFatalError")
}

// IsInvalidResumeToken reports InvalidResumeToken (260): the server rejects the
// token the stream was asked to resume from.
func IsInvalidResumeToken(err error) bool {
	return isMongoCommandError(err, "InvalidResumeToken")
}

// IsDatabaseDropPending checks if an error is caused by a database drop pending state.
// MongoDB returns this error (code 357) when an operation targets a database
// that is in the process of being dropped.
func IsDatabaseDropPending(err error) bool {
	return isMongoCommandError(err, "DatabaseDropPending")
}

// IsSplitPointAlreadyChunkBoundary reports whether a split failed because the point
// is already a chunk boundary. MongoDB returns this uncoded, so it is matched
// on the message.
func IsSplitPointAlreadyChunkBoundary(err error) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return strings.Contains(cmdErr.Message, "is a boundary key of existing chunk")
	}

	return false
}

// IsTransient reports whether an error is expected to clear on retry.
// Context cancellation is never transient — it signals intentional shutdown.
func IsTransient(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}

	if mongo.IsNetworkError(err) || mongo.IsTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	return isRetryable(err) || hasTransientCode(err)
}

// isRetryable reports whether the driver marks err as retryable, or leaves a
// dial failure unmarked.
func isRetryable(err error) bool {
	// A dial failure the driver leaves unlabeled surfaces as a
	// topology.ConnectionError wrapping a *net.OpError. wrapConnectionError
	// labels connection errors NetworkError except for DNS, x509 and TLS-record
	// errors, so a host that stops resolving during a partition would otherwise
	// be classified as terminal (connection refused is already labeled). A
	// permanently wrong host is indistinguishable from a partition at this
	// layer; callers bound the retries. x509 and TLS failures are not OpErrors
	// and stay terminal.
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}

	var le mongo.LabeledError
	if errors.As(err, &le) && le.HasErrorLabel("RetryableWriteError") {
		return true
	}

	var re interface{ Retryable() bool }

	return errors.As(err, &re) && re.Retryable()
}

// hasTransientCode reports whether err holds a server error code that is
// expected to clear on retry.
func hasTransientCode(err error) bool {
	// ServerError covers CommandError, WriteException, BulkWriteException and
	// WriteError, and ErrorCodes includes their write errors and write concern
	// error. The driver retries only labeled errors, so an unlabeled transient
	// code reaches the caller.
	var srvErr mongo.ServerError
	if errors.As(err, &srvErr) && slices.ContainsFunc(srvErr.ErrorCodes(), isTransientCode) {
		return true
	}

	// ClientBulkWrite, used against 8.0+ targets, returns
	// ClientBulkWriteException, which is not a ServerError.
	var cbwErr mongo.ClientBulkWriteException
	if errors.As(err, &cbwErr) && slices.ContainsFunc(cbwErr.ErrorCodes(), isTransientCode) {
		return true
	}

	// Collection.Drop and Database.CreateCollection return through the
	// driver's wrapErrors, which has no driver.WriteCommandError branch, so a
	// writeConcernError on those paths arrives as the raw driver type and
	// misses the ServerError branch above. RunCommand and IndexView convert
	// via processWriteError, so PCSM's collMod and createIndexes are
	// unaffected; this branch also covers them if that ever changes.
	var wcErr driver.WriteCommandError
	if errors.As(err, &wcErr) {
		for _, we := range wcErr.WriteErrors {
			if isTransientCode(int(we.Code)) {
				return true
			}
		}

		if wcErr.WriteConcernError != nil && isTransientCode(int(wcErr.WriteConcernError.Code)) {
			return true
		}
	}

	return false
}

func isTransientCode(code int) bool {
	codes := []int{
		// KeyNotFound (no cluster time signing key is available yet). The driver
		// converts the error of a failed authentication to a CommandError too.
		// It is matched by code: a message can name a database KeyNotFound.
		211,
		11602, // InterruptedDueToReplStateChange
		91,    // ShutdownInProgress
		189,   // PrimarySteppedDown
		117,   // ConflictingOperationInProgress (concurrent chunk migration/DDL)
		91331, // RetriableRemoteCommandFailure (config server remote moveRange)
		24,    // LockTimeout (donor migration lock)
		262,   // ExceededTimeLimit (chunk migration in flight)
		10107, // NotWritablePrimary
		13435, // NotPrimaryNoSecondaryOk
	}

	return slices.Contains(codes, code)
}

// IsChunkMigrationTransient extends IsTransient with Interrupted (11601), which
// MigrationSourceManager returns for a move torn down before completion. It is
// scoped to moveChunk retries only: globally, Interrupted is also what killOp
// returns, and the change replication bulk-write loop retries transient errors without
// bound. CallbackCanceled (90) is deliberately absent: the destination manager
// sets it only on its internal critical-section promise, after the sole waiter
// has already returned, so it never reaches a moveChunk client.
func IsChunkMigrationTransient(err error) bool {
	if IsTransient(err) {
		return true
	}

	return isMongoCommandError(err, "Interrupted")
}

// isRepeatableCommandTransient extends IsTransient with the other codes the driver
// retries for its own reads. It doesn't retry a command that it runs as is, so
// the caller does when the command is safe to repeat. The code can also be the one
// of a write concern error.
func isRepeatableCommandTransient(err error) bool {
	codes := []int{
		6,     // HostUnreachable
		7,     // HostNotFound
		89,    // NetworkTimeout
		133,   // FailedToSatisfyReadPreference (mongos: a shard has no primary for 20s)
		134,   // ReadConcernMajorityNotAvailableYet
		9001,  // SocketException
		11600, // InterruptedAtShutdown
		13436, // NotPrimaryOrSecondary
	}

	var srvErr mongo.ServerError

	return IsTransient(err) || errors.As(err, &srvErr) && slices.ContainsFunc(codes, srvErr.HasErrorCode)
}

func isMongoCommandError(err error, name string) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return cmdErr.Name == name
	}

	return false
}
