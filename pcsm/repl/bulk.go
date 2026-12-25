package repl

import (
	"context"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

//nolint:gochecknoglobals // Upsert takes a pointer; sharing one saves an allocation per write.
var yes = true // for ref

//nolint:gochecknoglobals // Read-only; the driver takes a collation as a pointer.
var simpleCollation = &options.Collation{Locale: "simple"}

//nolint:gochecknoglobals // Read-only; the driver takes options as a pointer.
var collectionBulkOptions = options.BulkWrite().
	SetOrdered(true).
	SetBypassDocumentValidation(false)

// Update operation chunking limits to prevent MongoDB's 125 MB BufBuilder overflow (error
// 13548) and to keep individual update payloads bounded. When a change event combines
// truncations with conflicting array-index updates or removed sub-paths, the conflicting
// operations are split off into separate $set/$unset follow-up operations, each its own
// update with its own MongoDB-side BufBuilder. maxBytesPerSetOp is the primary guard;
// maxFieldsPerSetOp is a secondary guard against degenerate cases with many tiny fields.
//
// The aggregate wire size of a single bulk command is capped at config.MaxWriteBatchSizeBytes
// (MongoDB's MaxMessageSizeBytes minus the standard message-header reserve). Per-op envelope
// overhead (model wrappers, nsInfo, command metadata) is not explicitly accounted for in
// cbw.bytes; the header reserve plus the empty-bulk exception in WouldOverflow provide the
// safety margin in practice.
const (
	maxFieldsPerSetOp = 100
	maxBytesPerSetOp  = 512 * 1024 // 512 KiB
)

// maxUpdateOperators is how many operators one update document can hold here:
// $set, $unset and $push.
const maxUpdateOperators = 3

// MongoDB server error codes with targeted write-recovery paths.
const (
	// errCodePathNotViable - "Cannot create field 'X' in element {Y: null}".
	// Parent path is not a viable container for the requested write.
	errCodePathNotViable = 28
	// errCodeNonExistentPath - a required path does not exist on the target
	// document (e.g. $rename source missing, certain $pop/$pull cases).
	errCodeNonExistentPath = 29
	// errCodeShardKeyNotFound - an upsert filter lacks the target shard key.
	// A replayed insert can predate sharding already applied on the target.
	errCodeShardKeyNotFound = 61
)

// updateOps holds the result of building update operations from a change stream event.
// When a change event combines an array truncation with conflicting indexed-write updates
// or removed sub-paths, the conflicting updates are split into follow-up $set/$unset
// operations so that no single update document carries both a $push (truncation) and a
// $set/$unset on the same array path - which MongoDB rejects as a path conflict - and so
// that no individual update accumulates enough work to exhaust MongoDB's 125 MB BufBuilder
// ceiling (error 13548).
type updateOps struct {
	// primary is the main update document.
	primary bson.D
	// followUp contains additional update documents (each with a single $set or $unset
	// operator) for fields that conflict with a truncation in the primary update. nil
	// when not needed.
	followUp []bson.D
}

// bulkWriter collects the DML operations of one bulk and applies them to the
// target. Every operation is added under its source namespace: the writer
// resolves the target database itself and keeps the source namespace for the
// source re-read of a repair.
type bulkWriter interface {
	Full() bool
	Empty() bool
	// WouldOverflow reports whether appending an operation of the given estimated
	// BSON byte size would push the bulk past config.MaxWriteBatchSizeBytes. It
	// returns false when the bulk is empty so a single oversized event can still be
	// sent on its own.
	WouldOverflow(estimate int) bool
	Do(ctx context.Context, m *mongo.Client) (int, error)

	Insert(ns catalog.Namespace, event *InsertEvent)
	Update(ns catalog.Namespace, event *UpdateEvent)
	Replace(ns catalog.Namespace, event *ReplaceEvent)
	Delete(ns catalog.Namespace, event *DeleteEvent)
}

type clientBulkWrite struct {
	writeConcern       *writeconcern.WriteConcern
	useSimpleCollation bool
	maxOpsSize         int
	bytes              int
	// writes holds the models to submit. Each addresses the resolved target
	// database of its operation.
	writes []mongo.ClientBulkWrite
	// sources holds the source namespace of every model in writes, at the same
	// index. A model names only its target, so this is the only place a repair
	// can take the namespace to re-read on the source from. Both slices are
	// appended in add, cut together in doWithRetry and cleared together in Do.
	sources []catalog.Namespace

	source   *mongo.Client
	resolver sel.Resolver
}

func newClientBulkWriter(
	size int, useSimpleCollation bool, source *mongo.Client, resolver sel.Resolver,
) *clientBulkWrite {
	return &clientBulkWrite{
		writeConcern:       writeconcern.Majority(),
		useSimpleCollation: useSimpleCollation,
		maxOpsSize:         size,
		writes:             make([]mongo.ClientBulkWrite, 0, size),
		sources:            make([]catalog.Namespace, 0, size),
		source:             source,
		resolver:           resolver,
	}
}

func (cbw *clientBulkWrite) Full() bool {
	return len(cbw.writes) >= cbw.maxOpsSize || cbw.bytes >= config.MaxWriteBatchSizeBytes
}

func (cbw *clientBulkWrite) Empty() bool {
	return len(cbw.writes) == 0
}

func (cbw *clientBulkWrite) WouldOverflow(estimate int) bool {
	return len(cbw.writes) > 0 && cbw.bytes+estimate > config.MaxWriteBatchSizeBytes
}

func (cbw *clientBulkWrite) Do(ctx context.Context, m *mongo.Client) (int, error) {
	totalSize := len(cbw.writes)

	err := cbw.doWithRetry(ctx, m, cbw.writes, cbw.sources)
	if err != nil {
		return 0, err
	}

	clear(cbw.writes)
	cbw.writes = cbw.writes[:0]
	clear(cbw.sources)
	cbw.sources = cbw.sources[:0]
	cbw.bytes = 0

	return totalSize, nil
}

// doWithRetry executes ordered bulk writes, repairing duplicate-key replacements
// and recoverable delta-update errors.
// In ordered mode, when an error occurs at index N, operations 0..N-1 are applied,
// operation N fails, and N+1..end are never executed. This function handles operation N
// and retries the remaining operations recursively.
//
// sources holds the source namespace of every operation in bulkWrites, at the
// same index. The two slices are always cut at the same index.
func (cbw *clientBulkWrite) doWithRetry(
	ctx context.Context,
	m *mongo.Client,
	bulkWrites []mongo.ClientBulkWrite,
	sources []catalog.Namespace,
) error {
	if len(bulkWrites) == 0 {
		return nil
	}

	var bulkErr error

	err := mdb.RetryWithBackoff(ctx, func() error {
		_, err := m.BulkWrite(ctx, bulkWrites, options.ClientBulkWrite().
			SetOrdered(true).SetBypassDocumentValidation(false).SetWriteConcern(cbw.writeConcern))
		bulkErr = err

		return errors.Wrap(err, "bulk write")
	}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
	if err == nil {
		return nil
	}

	// Try to handle duplicate key error with fallback
	idx, replacement := cbw.extractDuplicateKeyReplacement(bulkErr, bulkWrites)
	if replacement != nil {
		// The model names the target collection.
		write := bulkWrites[idx]
		coll := m.Database(write.Database).Collection(write.Collection,
			options.Collection().SetWriteConcern(cbw.writeConcern))

		err = replaceWithDeleteInsert(ctx, coll, sources[idx], replacement, cbw.useSimpleCollation)
		if err != nil {
			return err
		}

		// Retry remaining operations (from index+1 onwards)
		// These operations were never executed due to ordered semantics
		return cbw.doWithRetry(ctx, m, bulkWrites[idx+1:], sources[idx+1:])
	}

	idx, targetNS, filter := cbw.extractRecoverableUpdateTarget(bulkErr, bulkWrites)
	// Try to recover from a shape-mismatch update error by refetching the
	// document from source and applying it as an upserting replaceOne on
	// target (PCSM-314).
	if filter != nil {
		// The model names the target collection only. The namespace to
		// re-read on the source is the one kept for the failed operation.
		targetColl := m.Database(targetNS.Database).Collection(targetNS.Collection,
			options.Collection().SetWriteConcern(cbw.writeConcern))

		err = handleRecoverableUpdateError(ctx, cbw.source, targetColl, sources[idx], filter, cbw.useSimpleCollation)
		if err != nil {
			return err
		}

		// Retry remaining operations (from index+1 onwards)
		// These operations were never executed due to ordered semantics
		return cbw.doWithRetry(ctx, m, bulkWrites[idx+1:], sources[idx+1:])
	}

	return err
}

// extractDuplicateKeyReplacement checks if the error is a duplicate key error on a ReplaceOne
// operation and returns the index and replacement document. Returns -1, nil if not applicable.
// This writer requires MongoDB 8.0+, which routes single-document upserts without
// a full shard key; the pre-8.0 ShardKeyNotFound fallback belongs to collectionBulkWrite.
func (cbw *clientBulkWrite) extractDuplicateKeyReplacement(
	bulkErr error,
	writes []mongo.ClientBulkWrite,
) (int, any) {
	var bwe mongo.ClientBulkWriteException
	if !errors.As(bulkErr, &bwe) || len(bwe.WriteErrors) == 0 {
		return -1, nil
	}

	// Find the minimum index in the WriteErrors map
	// (in ordered mode, there should only be one error)
	minIdx := -1
	for idx := range bwe.WriteErrors {
		if minIdx == -1 || idx < minIdx {
			minIdx = idx
		}
	}

	firstErr := bwe.WriteErrors[minIdx]
	if !mongo.IsDuplicateKeyError(firstErr) || minIdx < 0 || minIdx >= len(writes) {
		return -1, nil
	}

	replaceModel, ok := writes[minIdx].Model.(*mongo.ClientReplaceOneModel)
	if !ok {
		return -1, nil
	}

	return minIdx, replaceModel.Replacement
}

// extractRecoverableUpdateTarget checks whether the bulk error is a
// recoverable delta-update failure (see isRecoverableUpdateError) on an
// Update op and returns the index of the failing op together with the
// namespace its model addresses on the target and its documentKey filter.
// Returns -1, _, nil when the error is not recoverable or the failing op is
// not an Update. The returned namespace is a target namespace: the caller
// opens the target collection with it and takes the source namespace to
// refetch from at the returned index of its own source namespaces.
//
// The failing op is the one at the WriteErrors map key, which is its position
// in writes. WriteError.Index is its position in the server batch the driver
// split the bulk into, so the two differ in every batch after the first.
func (cbw *clientBulkWrite) extractRecoverableUpdateTarget(
	bulkErr error,
	writes []mongo.ClientBulkWrite,
) (int, catalog.Namespace, bson.D) {
	var bwe mongo.ClientBulkWriteException

	if !errors.As(bulkErr, &bwe) || len(bwe.WriteErrors) == 0 {
		return -1, catalog.Namespace{}, nil
	}

	// Find the minimum key in the WriteErrors map
	// (in ordered mode, there should only be one error)
	minIdx := slices.Min(slices.Collect(maps.Keys(bwe.WriteErrors)))

	firstErr := bwe.WriteErrors[minIdx]
	if !isRecoverableUpdateError(firstErr.Code) || minIdx < 0 || minIdx >= len(writes) {
		return -1, catalog.Namespace{}, nil
	}

	op := writes[minIdx]

	updateModel, ok := op.Model.(*mongo.ClientUpdateOneModel)
	if !ok {
		return -1, catalog.Namespace{}, nil
	}

	filter, ok := updateModel.Filter.(bson.D)
	if !ok {
		return -1, catalog.Namespace{}, nil
	}

	targetNS := catalog.Namespace{Database: op.Database, Collection: op.Collection}

	return minIdx, targetNS, filter
}

func (cbw *clientBulkWrite) Insert(ns catalog.Namespace, event *InsertEvent) {
	m := &mongo.ClientReplaceOneModel{
		Filter:      event.DocumentKey,
		Replacement: event.FullDocument,
		Upsert:      &yes,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.add(ns, m)
	cbw.bytes += estimateBytes(event.DocumentKey, event.FullDocument)
}

func (cbw *clientBulkWrite) Update(ns catalog.Namespace, event *UpdateEvent) {
	ops := collectUpdateOps(event)

	// Marshal the document filter once and reuse for primary + every follow-up.
	filterLen := marshalLen(event.DocumentKey)

	m := &mongo.ClientUpdateOneModel{
		Filter: event.DocumentKey,
		Update: ops.primary,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.add(ns, m)
	cbw.bytes += filterLen + marshalLen(ops.primary)

	// Follow-up $set/$unset operations for fields split out due to truncation path
	// conflicts and BufBuilder limits. Each is a separate updateOne so MongoDB resets
	// its BufBuilder per operation. Ordered bulk writes guarantee sequential execution.
	for _, followUp := range ops.followUp {
		fm := &mongo.ClientUpdateOneModel{
			Filter: event.DocumentKey,
			Update: followUp,
		}

		if ns.Sharded && cbw.useSimpleCollation {
			fm.Collation = simpleCollation
		}

		cbw.add(ns, fm)
		cbw.bytes += filterLen + marshalLen(followUp)
	}
}

func (cbw *clientBulkWrite) Replace(ns catalog.Namespace, event *ReplaceEvent) {
	m := &mongo.ClientReplaceOneModel{
		Filter:      event.DocumentKey,
		Replacement: event.FullDocument,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.add(ns, m)
	cbw.bytes += estimateBytes(event.DocumentKey, event.FullDocument)
}

func (cbw *clientBulkWrite) Delete(ns catalog.Namespace, event *DeleteEvent) {
	m := &mongo.ClientDeleteOneModel{
		Filter: event.DocumentKey,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.add(ns, m)
	cbw.bytes += estimateBytes(event.DocumentKey, nil)
}

// add appends one model for source namespace ns: the model addresses the
// resolved target database, and ns is kept at the model's index.
func (cbw *clientBulkWrite) add(ns catalog.Namespace, model mongo.ClientWriteModel) {
	cbw.writes = append(cbw.writes, mongo.ClientBulkWrite{
		Database:   cbw.resolver.Target(ns.Database),
		Collection: ns.Collection,
		Model:      model,
	})
	cbw.sources = append(cbw.sources, ns)
}

type collectionBulkWrite struct {
	writeConcern       *writeconcern.WriteConcern
	useSimpleCollation bool
	maxOpsSize         int
	count              int
	bytes              int
	// writes groups the models by source namespace. The target database is
	// resolved only where Do opens the target collection.
	writes map[string][]mongo.WriteModel

	source   *mongo.Client
	resolver sel.Resolver
}

func newCollectionBulkWriter(
	size int, nonDefaultCollationSupport bool, source *mongo.Client, resolver sel.Resolver,
) *collectionBulkWrite {
	return &collectionBulkWrite{
		writeConcern:       writeconcern.Majority(),
		useSimpleCollation: nonDefaultCollationSupport,
		maxOpsSize:         size,
		writes:             make(map[string][]mongo.WriteModel),
		source:             source,
		resolver:           resolver,
	}
}

func (cbw *collectionBulkWrite) Full() bool {
	return cbw.count >= cbw.maxOpsSize || cbw.bytes >= config.MaxWriteBatchSizeBytes
}

func (cbw *collectionBulkWrite) Empty() bool {
	return cbw.count == 0
}

func (cbw *collectionBulkWrite) WouldOverflow(estimate int) bool {
	return cbw.count > 0 && cbw.bytes+estimate > config.MaxWriteBatchSizeBytes
}

func (cbw *collectionBulkWrite) Do(ctx context.Context, m *mongo.Client) (int, error) {
	var total atomic.Int64

	grp, grpCtx := errgroup.WithContext(ctx)
	grp.SetLimit(runtime.NumCPU())

	for ns, ops := range cbw.writes {
		namespace, err := catalog.ParseNamespace(ns)
		if err != nil {
			return 0, errors.Wrapf(err, "parse namespace %q", ns)
		}

		grp.Go(func() error {
			// namespace stays the source namespace; only the handle is resolved.
			mcoll := m.Database(cbw.resolver.Target(namespace.Database)).Collection(namespace.Collection,
				options.Collection().SetWriteConcern(cbw.writeConcern))

			err := cbw.doWithRetry(grpCtx, mcoll, namespace, ops)
			if err != nil {
				return err
			}

			total.Add(int64(len(ops)))

			return nil
		})
	}

	err := grp.Wait()
	if err != nil {
		return 0, err //nolint:wrapcheck // doWithRetry already names the failed write.
	}

	clear(cbw.writes)
	cbw.count = 0
	cbw.bytes = 0

	return int(total.Load()), nil
}

// doWithRetry executes ordered bulk writes for one namespace, repairing
// duplicate-key replacements, inserts missing a shard key, and recoverable delta updates.
// In ordered mode, when an error occurs at index N, operations 0..N-1 are applied,
// operation N fails, and N+1..end are never executed. This function handles operation N
// and retries the remaining operations recursively.
//
// coll is the target collection and ns the source namespace its operations
// come from.
func (cbw *collectionBulkWrite) doWithRetry(
	ctx context.Context,
	coll *mongo.Collection,
	ns catalog.Namespace,
	bulkWrites []mongo.WriteModel,
) error {
	if len(bulkWrites) == 0 {
		return nil
	}

	var bulkErr error

	err := mdb.RetryWithBackoff(ctx, func() error {
		_, err := coll.BulkWrite(ctx, bulkWrites, collectionBulkOptions)
		bulkErr = err

		return errors.Wrapf(err, "bulk write %q", ns)
	}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
	if err == nil {
		return nil
	}

	idx, replacement := cbw.extractReplacementFallback(bulkErr, bulkWrites)
	// Retry a duplicate key or an insert recorded before target sharding.
	if replacement != nil {
		err = replaceWithDeleteInsert(ctx, coll, ns, replacement, cbw.useSimpleCollation)
		if err != nil {
			return err
		}

		// Retry remaining operations (from index+1 onwards)
		// These operations were never executed due to ordered semantics
		return cbw.doWithRetry(ctx, coll, ns, bulkWrites[idx+1:])
	}

	idx, filter := cbw.extractRecoverableUpdateTarget(bulkErr, bulkWrites)
	// Try to recover from a shape-mismatch update error by refetching the
	// document from source and applying it as an upserting replaceOne on
	// target (PCSM-314).
	if filter != nil {
		err = handleRecoverableUpdateError(ctx, cbw.source, coll, ns, filter, cbw.useSimpleCollation)
		if err != nil {
			return err
		}

		// Retry remaining operations (from index+1 onwards)
		// These operations were never executed due to ordered semantics
		return cbw.doWithRetry(ctx, coll, ns, bulkWrites[idx+1:])
	}

	return err
}

// extractReplacementFallback finds a replacement that can be reapplied with
// delete+insert. ShardKeyNotFound is recoverable only for upserting inserts:
// their historical documentKey can omit a shard key the target now requires,
// even when the restored catalog still describes an unsharded collection.
func (cbw *collectionBulkWrite) extractReplacementFallback(
	bulkErr error,
	ops []mongo.WriteModel,
) (int, any) {
	var bwe mongo.BulkWriteException
	if !errors.As(bulkErr, &bwe) || len(bwe.WriteErrors) == 0 {
		return -1, nil
	}

	firstErr := bwe.WriteErrors[0]
	if firstErr.Index < 0 || firstErr.Index >= len(ops) {
		return -1, nil
	}

	replaceModel, ok := ops[firstErr.Index].(*mongo.ReplaceOneModel)
	if !ok {
		return -1, nil
	}

	if !mongo.IsDuplicateKeyError(firstErr) &&
		(firstErr.Code != errCodeShardKeyNotFound || replaceModel.Upsert == nil || !*replaceModel.Upsert) {
		return -1, nil
	}

	return firstErr.Index, replaceModel.Replacement
}

// extractRecoverableUpdateTarget checks whether the bulk error is a
// recoverable delta-update failure (see isRecoverableUpdateError) on an
// Update op and returns the index of the failing op together with its
// documentKey filter. Returns -1, nil when the error is not recoverable or
// the failing op is not an Update. The caller uses the filter to refetch
// the document from source.
func (cbw *collectionBulkWrite) extractRecoverableUpdateTarget(
	bulkErr error,
	ops []mongo.WriteModel,
) (int, bson.D) {
	var bwe mongo.BulkWriteException
	if !errors.As(bulkErr, &bwe) || len(bwe.WriteErrors) == 0 {
		return -1, nil
	}

	firstErr := bwe.WriteErrors[0]
	if firstErr.Index < 0 || firstErr.Index >= len(ops) {
		return -1, nil
	}

	if !isRecoverableUpdateError(firstErr.Code) {
		return -1, nil
	}

	updateModel, ok := ops[firstErr.Index].(*mongo.UpdateOneModel)
	if !ok {
		return -1, nil
	}

	filter, ok := updateModel.Filter.(bson.D)
	if !ok {
		return -1, nil
	}

	return firstErr.Index, filter
}

func (cbw *collectionBulkWrite) Insert(ns catalog.Namespace, event *InsertEvent) {
	missingShardKeys := bson.D{}

	if ns.Sharded && ns.ShardKey != nil {
		for _, k := range ns.ShardKey {
			_, err := event.FullDocument.LookupErr(k.Key)
			if err != nil {
				missingShardKeys = append(missingShardKeys, bson.E{Key: k.Key, Value: nil})
			}
		}
	}

	// Include nulls for missing shard key fields in the replaceOne filter,
	// so upserts can target documents without those fields on pre-8.0 MongoDB.
	event.DocumentKey = append(event.DocumentKey, missingShardKeys...)

	m := &mongo.ReplaceOneModel{
		Filter:      event.DocumentKey,
		Replacement: event.FullDocument,
		Upsert:      &yes,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.writes[ns.String()] = append(cbw.writes[ns.String()], m)

	cbw.count++
	cbw.bytes += estimateBytes(event.DocumentKey, event.FullDocument)
}

func (cbw *collectionBulkWrite) Update(ns catalog.Namespace, event *UpdateEvent) {
	ops := collectUpdateOps(event)

	filterLen := marshalLen(event.DocumentKey)

	m := &mongo.UpdateOneModel{
		Filter: event.DocumentKey,
		Update: ops.primary,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.writes[ns.String()] = append(cbw.writes[ns.String()], m)
	cbw.count++
	cbw.bytes += filterLen + marshalLen(ops.primary)

	// Follow-up $set/$unset operations for fields split out due to truncation path
	// conflicts and BufBuilder limits.
	for _, followUp := range ops.followUp {
		fm := &mongo.UpdateOneModel{
			Filter: event.DocumentKey,
			Update: followUp,
		}

		if ns.Sharded && cbw.useSimpleCollation {
			fm.Collation = simpleCollation
		}

		cbw.writes[ns.String()] = append(cbw.writes[ns.String()], fm)
		cbw.count++
		cbw.bytes += filterLen + marshalLen(followUp)
	}
}

func (cbw *collectionBulkWrite) Replace(ns catalog.Namespace, event *ReplaceEvent) {
	m := &mongo.ReplaceOneModel{
		Filter:      event.DocumentKey,
		Replacement: event.FullDocument,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.writes[ns.String()] = append(cbw.writes[ns.String()], m)

	cbw.count++
	cbw.bytes += estimateBytes(event.DocumentKey, event.FullDocument)
}

func (cbw *collectionBulkWrite) Delete(ns catalog.Namespace, event *DeleteEvent) {
	m := &mongo.DeleteOneModel{
		Filter: event.DocumentKey,
	}

	if ns.Sharded && cbw.useSimpleCollation {
		m.Collation = simpleCollation
	}

	cbw.writes[ns.String()] = append(cbw.writes[ns.String()], m)

	cbw.count++
	cbw.bytes += estimateBytes(event.DocumentKey, nil)
}

// estimateEventBytes returns the approximate BSON byte size that an event will contribute
// to a bulk write. Used by the worker to preflight WouldOverflow before adding to the
// current bulk. An empty bulk may accept one event larger than the byte budget.
func estimateEventBytes(parsed any) int {
	switch e := parsed.(type) {
	case InsertEvent:
		return estimateBytes(e.DocumentKey, e.FullDocument)
	case ReplaceEvent:
		return estimateBytes(e.DocumentKey, e.FullDocument)
	case DeleteEvent:
		return estimateBytes(e.DocumentKey, nil)
	case UpdateEvent:
		ops := collectUpdateOps(&e)

		filterLen := marshalLen(e.DocumentKey)
		total := filterLen + marshalLen(ops.primary)

		for _, fu := range ops.followUp {
			total += filterLen + marshalLen(fu)
		}

		return total
	default:
		return 0
	}
}

// replaceWithDeleteInsert reapplies a replacement by deleting its current _id
// match before inserting the historical document, regardless of its shard key.
// coll is the target collection; ns is the source namespace of the operation
// and is only logged.
func replaceWithDeleteInsert(
	ctx context.Context,
	coll *mongo.Collection,
	ns catalog.Namespace,
	replacement any,
	useSimpleCollation bool,
) error {
	// Extract _id from the replacement document
	var doc bson.D

	data, err := bson.Marshal(replacement)
	if err != nil {
		return errors.Wrap(err, "marshal replacement document")
	}

	err = bson.Unmarshal(data, &doc)
	if err != nil {
		return errors.Wrap(err, "unmarshal replacement document")
	}

	// Find _id in document
	var docID any
	for _, elem := range doc {
		if elem.Key == "_id" {
			docID = elem.Value

			break
		}
	}

	if docID == nil {
		return errors.New("no _id found in replacement document")
	}

	log.Ctx(ctx).With(targetWriteAttrs(ns, coll)...).
		Infof("Retrying with delete+insert fallback for _id: %v", docID)

	deleteOpts := options.DeleteOne()
	if useSimpleCollation {
		deleteOpts.SetCollation(simpleCollation)
	}

	err = mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, inner := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: docID}}, deleteOpts)

		return inner //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.Wrap(err, "delete before insert")
	}

	err = mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, inner := coll.InsertOne(ctx, replacement)

		return inner //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return errors.Wrap(err, "insert after delete")
	}

	return nil
}

// handleRecoverableUpdateError recovers from a shape-mismatch bulk write
// error (see isRecoverableUpdateError) by refetching the affected document
// from source and applying it to target via an upserting replaceOne. When
// the document is missing on source (deleted between the change-stream
// event and the refetch), the target document is removed instead. The
// filter is the change event's documentKey (typically {_id: X}).
//
// ns is the source namespace: the document is read from it and it is the
// namespace logged. targetColl is the collection written, which is in another
// database when the source database is mapped.
//
// This is the recovery path for PCSM-314: change-stream delta updates
// emitted against an array index or path that has shifted on the target's
// cloned snapshot raise errors such as "Cannot create field 'X' in element
// {Y: null}" (PathNotViable) or "path does not exist" (NonExistentPath).
// Refetching from source produces an authoritative replacement that
// supersedes the failed delta.
func handleRecoverableUpdateError(
	ctx context.Context,
	source *mongo.Client,
	targetColl *mongo.Collection,
	ns catalog.Namespace,
	filter bson.D,
	useSimpleCollation bool,
) error {
	if source == nil {
		return errors.New("recoverable-update recovery requires source client")
	}

	sourceColl := source.Database(ns.Database).Collection(ns.Collection)

	var doc bson.D

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		return sourceColl.FindOne(ctx, filter).Decode(&doc)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// Doc deleted on source between the change event and the refetch.
		// Delete on target idempotently; the eventual delete event from the
		// change stream will be a no-op.
		return deleteTargetAfterSourceMissing(ctx, targetColl, ns, filter, useSimpleCollation)
	}

	if err != nil {
		return errors.Wrap(err, "refetch from source")
	}

	log.Ctx(ctx).With(targetWriteAttrs(ns, targetColl)...).
		Infof("Recoverable-update recovery: replacing target from source for %v", filter)

	replaceOpts := options.Replace().SetUpsert(true)
	if useSimpleCollation {
		replaceOpts.SetCollation(simpleCollation)
	}

	err = mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, inner := targetColl.ReplaceOne(ctx, filter, doc, replaceOpts)

		return inner //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return errors.Wrap(err, "replace target with source doc")
	}

	return nil
}

// deleteTargetAfterSourceMissing performs an idempotent DeleteOne on the
// target when the source document is missing during recoverable-update
// recovery. useSimpleCollation applies the same collation as the replacement path.
// ns is the source namespace and is only logged.
func deleteTargetAfterSourceMissing(
	ctx context.Context,
	targetColl *mongo.Collection,
	ns catalog.Namespace,
	filter bson.D,
	useSimpleCollation bool,
) error {
	log.Ctx(ctx).With(targetWriteAttrs(ns, targetColl)...).
		Infof("Recoverable-update recovery: source doc missing for %v, deleting target", filter)

	deleteOpts := options.DeleteOne()
	if useSimpleCollation {
		deleteOpts.SetCollation(simpleCollation)
	}

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, inner := targetColl.DeleteOne(ctx, filter, deleteOpts)

		return inner //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.Wrap(err, "delete target after source missing")
	}

	return nil
}

// isRecoverableUpdateError reports whether code identifies a delta-update
// failure that is recoverable by refetching the document from source and
// applying it as an upserting replaceOne on target.
func isRecoverableUpdateError(code int) bool {
	return code == errCodePathNotViable || code == errCodeNonExistentPath
}

// estimateBytes approximates the wire size contribution of a bulk write operation by
// marshaling its filter and payload (update doc or replacement doc). Used as the per-bulk
// byte budget signal for Full() to keep aggregate command size below MongoDB's
// MaxMessageSizeBytes wire-protocol limit. Marshal errors yield a zero estimate, which is
// fine because the count-based Full() condition still applies.
func estimateBytes(filter, payload any) int {
	return marshalLen(filter) + marshalLen(payload)
}

// collectUpdateOps builds the update operations for a change stream UpdateEvent. When no
// truncated array path conflicts with any updated or removed field, a single classic
// update document is emitted in updateOps.primary. Otherwise it dispatches to
// collectUpdateOpsWithConflicts to split conflicting writes into ordered follow-up updates.
func collectUpdateOps(event *UpdateEvent) updateOps {
	if len(event.UpdateDescription.TruncatedArrays) != 0 {
		prefixes := truncatedPrefixes(event)

		if hasTruncationConflict(event, prefixes) {
			return collectUpdateOpsWithConflicts(event, prefixes)
		}
	}

	ops := make(bson.D, 0, maxUpdateOperators)

	if len(event.UpdateDescription.UpdatedFields) != 0 {
		ops = append(ops, bson.E{Key: "$set", Value: event.UpdateDescription.UpdatedFields})
	}

	if len(event.UpdateDescription.RemovedFields) != 0 {
		fields := make(bson.D, len(event.UpdateDescription.RemovedFields))
		for i, field := range event.UpdateDescription.RemovedFields {
			fields[i].Key = field
			fields[i].Value = 1
		}

		ops = append(ops, bson.E{Key: "$unset", Value: fields})
	}

	if len(event.UpdateDescription.TruncatedArrays) != 0 {
		fields := make(bson.D, len(event.UpdateDescription.TruncatedArrays))
		for i, field := range event.UpdateDescription.TruncatedArrays {
			fields[i].Key = field.Field
			fields[i].Value = bson.D{{Key: "$each", Value: bson.A{}}, {Key: "$slice", Value: field.NewSize}}
		}

		ops = append(ops, bson.E{Key: "$push", Value: fields})
	}

	return updateOps{primary: ops}
}

// truncatedPrefixes extracts the list of truncated array paths from an UpdateEvent so they
// can be reused by both the dispatch check and the partitioning logic.
func truncatedPrefixes(event *UpdateEvent) []string {
	prefixes := make([]string, 0, len(event.UpdateDescription.TruncatedArrays))
	for _, ta := range event.UpdateDescription.TruncatedArrays {
		prefixes = append(prefixes, ta.Field)
	}

	return prefixes
}

// hasTruncationConflict reports whether event sets or removes a field in conflict
// with one of the truncated-array paths in prefixes.
func hasTruncationConflict(event *UpdateEvent, prefixes []string) bool {
	return slices.ContainsFunc(event.UpdateDescription.UpdatedFields, func(field bson.E) bool {
		return conflictsWithTruncation(field.Key, prefixes)
	}) || slices.ContainsFunc(event.UpdateDescription.RemovedFields, func(field string) bool {
		return conflictsWithTruncation(field, prefixes)
	})
}

// collectUpdateOpsWithConflicts builds update operations for change events where one or
// more updated fields or removed fields target a path inside a truncated array (e.g.
// truncation of "arr" together with a write to "arr.5" or a removal of "arr.0.x"). MongoDB
// rejects an update document that combines a $push (truncation) with a $set or $unset on
// the same array path, so the work is split across multiple ordered update operations:
//
//	primary update:   $push (truncations) + $unset (non-conflicting removed) +
//	                  $set (non-conflicting updated)
//	follow-up update: $set (conflicting updated) and $unset (conflicting removed),
//	                  chunked by maxBytesPerSetOp / maxFieldsPerSetOp to keep each
//	                  individual update bounded
//
// Splitting also bounds per-update work on the target side, keeping each update under
// MongoDB's 125 MB BufBuilder ceiling (error 13548, PCSM-305).
func collectUpdateOpsWithConflicts(event *UpdateEvent, prefixes []string) updateOps {
	primary := make(bson.D, 0, maxUpdateOperators)

	// Truncations → $push: {field: {$each: [], $slice: NewSize}}.
	if len(event.UpdateDescription.TruncatedArrays) != 0 {
		fields := make(bson.D, len(event.UpdateDescription.TruncatedArrays))
		for i, ta := range event.UpdateDescription.TruncatedArrays {
			fields[i].Key = ta.Field
			fields[i].Value = bson.D{{Key: "$each", Value: bson.A{}}, {Key: "$slice", Value: ta.NewSize}}
		}

		primary = append(primary, bson.E{Key: "$push", Value: fields})
	}

	// Partition removed fields: non-conflicting → primary $unset; conflicting → follow-up.
	nonConflictingUnset := make(bson.D, 0, len(event.UpdateDescription.RemovedFields))
	conflictingUnset := make(bson.D, 0, len(event.UpdateDescription.RemovedFields))

	for _, field := range event.UpdateDescription.RemovedFields {
		if conflictsWithTruncation(field, prefixes) {
			conflictingUnset = append(conflictingUnset, bson.E{Key: field, Value: 1})

			continue
		}

		nonConflictingUnset = append(nonConflictingUnset, bson.E{Key: field, Value: 1})
	}

	if len(nonConflictingUnset) != 0 {
		primary = append(primary, bson.E{Key: "$unset", Value: nonConflictingUnset})
	}

	// Partition updated fields: non-conflicting → primary $set; conflicting → follow-up.
	nonConflictingSet := make(bson.D, 0, len(event.UpdateDescription.UpdatedFields))
	conflictingSet := make(bson.D, 0, len(event.UpdateDescription.UpdatedFields))

	for _, field := range event.UpdateDescription.UpdatedFields {
		if conflictsWithTruncation(field.Key, prefixes) {
			conflictingSet = append(conflictingSet, bson.E{Key: field.Key, Value: field.Value})

			continue
		}

		nonConflictingSet = append(nonConflictingSet, bson.E{Key: field.Key, Value: field.Value})
	}

	if len(nonConflictingSet) != 0 {
		primary = append(primary, bson.E{Key: "$set", Value: nonConflictingSet})
	}

	// Follow-up ops carry only conflicting (truncation-path) fields. They are chunked by
	// maxBytesPerSetOp / maxFieldsPerSetOp so each individual update is bounded - this
	// caps the per-update wire size and keeps target plan execution cheap. Each follow-up
	// is a separate ordered update operation; MongoDB resets BufBuilder between operations.
	var followUp []bson.D

	followUp = appendFieldChunks(followUp, "$set", conflictingSet)
	followUp = appendFieldChunks(followUp, "$unset", conflictingUnset)

	return updateOps{primary: primary, followUp: followUp}
}

// appendFieldChunks splits fields into bounded follow-up update documents, each carrying a
// single op operator (e.g. "$set" or "$unset"). Chunks are bounded by maxBytesPerSetOp and
// maxFieldsPerSetOp. Returns followUp with the new chunks appended.
func appendFieldChunks(followUp []bson.D, op string, fields bson.D) []bson.D {
	if len(fields) == 0 {
		return followUp
	}

	chunkStart := 0
	chunkBytes := 0

	for i := range fields {
		chunkBytes += marshalLen(bson.D{fields[i]})

		if chunkBytes >= maxBytesPerSetOp || (i-chunkStart+1) >= maxFieldsPerSetOp {
			followUp = append(followUp, bson.D{{Key: op, Value: fields[chunkStart : i+1]}})
			chunkStart = i + 1
			chunkBytes = 0
		}
	}

	if chunkStart < len(fields) {
		followUp = append(followUp, bson.D{{Key: op, Value: fields[chunkStart:]}})
	}

	return followUp
}

// marshalLen returns the marshaled BSON length of v, or 0 if v is nil or marshaling fails.
// Special-cases bson.Raw (already a complete BSON document) to avoid a redundant marshal.
func marshalLen(v any) int {
	if v == nil {
		return 0
	}

	if r, ok := v.(bson.Raw); ok {
		return len(r)
	}

	b, err := bson.Marshal(v)
	if err != nil {
		return 0
	}

	return len(b)
}

// targetWriteAttrs returns the log attributes of a write that applies an
// operation of source namespace ns to targetColl: ns, and targetNs when the
// collection written has another name than the source namespace.
func targetWriteAttrs(ns catalog.Namespace, targetColl *mongo.Collection) []log.AttrFn {
	attrs := []log.AttrFn{log.NS(ns.Database, ns.Collection)}

	targetDB := targetColl.Database().Name()
	if targetDB != ns.Database || targetColl.Name() != ns.Collection {
		attrs = append(attrs, log.TargetNS(targetDB, targetColl.Name()))
	}

	return attrs
}

// conflictsWithTruncation reports whether key is the same as, or a sub-path of, any
// truncated-array path in prefixes. A conflict means the field cannot share an update
// document with the truncation $push and must be deferred to a separate follow-up.
func conflictsWithTruncation(key string, prefixes []string) bool {
	for _, p := range prefixes {
		if key == p || strings.HasPrefix(key, p+".") {
			return true
		}
	}

	return false
}
