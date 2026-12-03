package clone

import (
	"cmp"
	"context"
	"slices"
	"sort"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

const hashedKeyType = "hashed"

// presplitSizeWorkers bounds the parallel chunk dataSize estimates per collection.
const presplitSizeWorkers = 4

// shardSizes tracks cumulative estimated bytes and chunk counts assigned to
// each target shard across all collections in a run.
type shardSizes struct {
	mu     sync.Mutex
	sizes  map[string]int64
	counts map[string]int
	// held remembers, per source namespace, the chunk sizes and owners currently
	// charged above, so a collection that is dropped and sharded again
	// (resume after a suspension, rename) releases its earlier charge instead
	// of being counted twice.
	held map[string]heldPlacement
}

type heldPlacement struct {
	chunkSizes []int64
	owners     []string
}

func newShardSizes() *shardSizes {
	return &shardSizes{
		sizes:  make(map[string]int64),
		counts: make(map[string]int),
		held:   make(map[string]heldPlacement),
	}
}

// record remembers the charge currently held for ns. owners is index-aligned
// with chunkSizes; an empty or missing owner carries no charge.
func (s *shardSizes) record(ns string, chunkSizes []int64, owners []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.held[ns] = heldPlacement{chunkSizes: slices.Clone(chunkSizes), owners: slices.Clone(owners)}
}

// release removes the charge recorded for ns. It is a no-op when nothing was
// recorded for it.
func (s *shardSizes) release(ns string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held, ok := s.held[ns]
	if !ok {
		return
	}

	delete(s.held, ns)

	for i, owner := range held.owners {
		if owner == "" || i >= len(held.chunkSizes) {
			continue
		}

		s.sizes[owner] -= held.chunkSizes[i]
		s.counts[owner]--
	}
}

// hasHashedField reports whether any field of the shard key is hashed.
// MongoDB forbids splitting a hashed shard key with `middle` (the mechanism
// this presplit uses), so a hashed component anywhere disqualifies the whole
// key from ranged presplitting.
func hasHashedField(shardKey bson.D) bool {
	for _, e := range shardKey {
		if v, ok := e.Value.(string); ok && v == hashedKeyType {
			return true
		}
	}

	return false
}

// presplit recreates a balanced chunk layout on the empty target collection so
// that clone writes spread across all shards instead of piling onto one. It runs
// after ShardCollection has succeeded, which implies the target is a mongos.
//
// ns is the source namespace: the source is read by it and the placement
// ledger is keyed by it. The target collection is the same collection in the
// target database that resolver gives for ns.Database.
func presplit(
	ctx context.Context,
	source, target *mongo.Client,
	resolver sel.Resolver,
	ns catalog.Namespace,
	shInfo *mdb.ShardingInfo,
	targetShardSizes *shardSizes,
) error {
	switch {
	case hasHashedField(shInfo.ShardKey):
		// For a hashed prefix, shardCollection already spreads chunks evenly across shards;
		// for a non-hashed prefix, it creates a single initial chunk. Either
		// way the native layout is kept and no pre-split is performed.
		return nil

	case len(shInfo.Chunks) <= 1:
		return nil

	default:
		srcShards, err := mdb.ListShards(ctx, source)
		if err != nil {
			return errors.Wrap(err, "list source shards")
		}

		tgtShards, err := mdb.ListShards(ctx, target)
		if err != nil {
			return errors.Wrap(err, "list target shards")
		}

		if len(srcShards) == len(tgtShards) {
			return presplitRangedEven(ctx, target, resolver, ns, shInfo, srcShards, tgtShards)
		}

		return presplitRangedUneven(ctx, source, target, resolver, ns, shInfo, tgtShards, targetShardSizes)
	}
}

// presplitRangedEven mirrors the source's ranged layout when source and target
// have the same number of shards: replay the source boundaries and move each
// chunk to the target shard paired with its source owner (both shard lists
// sorted, index to index).
func presplitRangedEven(
	ctx context.Context,
	target *mongo.Client,
	resolver sel.Resolver,
	ns catalog.Namespace,
	shInfo *mdb.ShardingInfo,
	srcShards, tgtShards []string,
) error {
	pairing := pairShards(srcShards, tgtShards)

	assignment := make([]string, len(shInfo.Chunks))
	for i, chunk := range shInfo.Chunks {
		dst, ok := pairing[chunk.Shard]
		if !ok {
			return errors.Errorf(
				"presplit %s: source shard %q owning a chunk is missing from the source shard list",
				ns.String(), chunk.Shard,
			)
		}

		assignment[i] = dst
	}

	_, moves, err := replayAndPlace(ctx, target, resolver, ns, shInfo, assignment)
	if err != nil {
		return err
	}

	log.Ctx(ctx).With(nsAttrs(resolver, ns)...).Infof(
		"Pre-split ranged collection %s: mirrored %d chunks across %d shards (%d moves)",
		ns.String(), len(shInfo.Chunks), len(tgtShards), moves,
	)

	return nil
}

// presplitRangedUneven handles unequal shard counts by placing positive-size
// chunks on the lightest target shard and zero-size chunks on the least-used
// target shard. Cumulative byte sizes and chunk counts carry across collections.
func presplitRangedUneven(
	ctx context.Context,
	source, target *mongo.Client,
	resolver sel.Resolver,
	ns catalog.Namespace,
	shInfo *mdb.ShardingInfo,
	tgtShards []string,
	targetShardSizes *shardSizes,
) error {
	chunkSizes, err := estimateChunkSizes(ctx, source, ns, shInfo)
	if err != nil {
		return err
	}

	assignment := targetShardSizes.assignLargestFirst(chunkSizes, tgtShards)

	placed, moves, err := replayAndPlace(ctx, target, resolver, ns, shInfo, assignment)
	if err != nil {
		// The caller keeps cloning with whatever layout exists, so the ledger
		// must reflect where the chunks actually are, not where they were meant
		// to go, or later collections pack around phantom load.
		targetShardSizes.reconcile(chunkSizes, assignment, placed)
		targetShardSizes.record(ns.String(), chunkSizes, placed)

		return err
	}

	targetShardSizes.record(ns.String(), chunkSizes, assignment)

	log.Ctx(ctx).With(nsAttrs(resolver, ns)...).Infof(
		"Pre-split ranged collection %s: size-weighted %d chunks across %d shards (%d moves)",
		ns.String(), len(shInfo.Chunks), len(tgtShards), moves,
	)

	return nil
}

// replayAndPlace splits the target at every source boundary, then moves each
// resulting chunk to its assigned shard (assignment is index-aligned with
// shInfo.Chunks). It returns the last known owners in chunk order and the
// number of successful moves. Placement is nil if splitting or reading and
// validating the target layout fails.
//
// ns is the source namespace. Every command names the target collection: the
// same collection in the target database that resolver gives for ns.Database.
func replayAndPlace(
	ctx context.Context,
	target *mongo.Client,
	resolver sel.Resolver,
	ns catalog.Namespace,
	shInfo *mdb.ShardingInfo,
	assignment []string,
) ([]string, int, error) {
	targetDB := resolver.Target(ns.Database)
	targetNS := targetDB + "." + ns.Collection

	// The first chunk's lower bound is the collection minimum, not a split point.
	for _, chunk := range shInfo.Chunks[1:] {
		err := mdb.SplitChunkAt(ctx, target, targetNS, chunk.Min)
		if err != nil {
			return nil, 0, errors.Wrap(err, "split chunk")
		}
	}

	tgtInfo, err := mdb.GetCollectionShardingInfo(ctx, target, targetDB, ns.Collection)
	if err != nil {
		return nil, 0, errors.Wrap(err, "get target sharding info")
	}

	if len(tgtInfo.Chunks) != len(shInfo.Chunks) {
		return nil, 0, errors.Errorf(
			"target has %d chunks after split, expected %d",
			len(tgtInfo.Chunks), len(shInfo.Chunks),
		)
	}

	placed := make([]string, len(tgtInfo.Chunks))
	for i, tgtChunk := range tgtInfo.Chunks {
		placed[i] = tgtChunk.Shard
	}

	moves := 0
	for i, tgtChunk := range tgtInfo.Chunks {
		dstShard := assignment[i]
		if tgtChunk.Shard == dstShard {
			continue
		}

		err = mdb.MoveChunk(ctx, target, targetNS, tgtChunk.Min, tgtChunk.Max, dstShard)
		if err != nil {
			return placed, moves, errors.Wrap(err, "move chunk")
		}

		placed[i] = dstShard
		moves++
	}

	return placed, moves, nil
}

// estimateChunkSizes returns the estimated byte size of each source chunk, in
// chunk order, using bounded parallelism. ns is the source namespace.
func estimateChunkSizes(
	ctx context.Context,
	source *mongo.Client,
	ns catalog.Namespace,
	shInfo *mdb.ShardingInfo,
) ([]int64, error) {
	sizes := make([]int64, len(shInfo.Chunks))

	grp, grpCtx := errgroup.WithContext(ctx)
	grp.SetLimit(presplitSizeWorkers)

	for i, chunk := range shInfo.Chunks {
		grp.Go(func() error {
			size, err := mdb.EstimateChunkSize(
				grpCtx, source, ns.String(), shInfo.ShardKey, chunk.Min, chunk.Max,
			)
			if err != nil {
				return errors.Wrap(err, "estimate chunk size")
			}

			sizes[i] = size

			return nil
		})
	}

	err := grp.Wait()
	if err != nil {
		return nil, errors.Wrap(err, "estimate chunk sizes")
	}

	return sizes, nil
}

// assignLargestFirst assigns chunks in stable descending size order and returns
// assignments in original chunk order. Positive-size chunks prefer the lowest
// cumulative byte size, then chunk count; zero-size chunks prefer the lowest
// chunk count, then byte size. Target-shard order breaks remaining ties.
func (s *shardSizes) assignLargestFirst(chunkSizes []int64, tgtShards []string) []string {
	order := make([]int, len(chunkSizes))
	for i := range order {
		order[i] = i
	}

	sort.SliceStable(order, func(a, b int) bool {
		return chunkSizes[order[a]] > chunkSizes[order[b]]
	})

	s.mu.Lock()
	defer s.mu.Unlock()

	assignment := make([]string, len(chunkSizes))
	for _, idx := range order {
		lightest := s.lightest(tgtShards, chunkSizes[idx])

		assignment[idx] = lightest
		s.sizes[lightest] += chunkSizes[idx]
		s.counts[lightest]++
	}

	return assignment
}

// lightest picks the target shard for a chunk of the given size. A sized chunk
// goes by cumulative bytes, then chunk count. A zero-size chunk carries no
// bytes, so byte balance says nothing about it: it goes by chunk count, then
// bytes. Ties fall to the earlier entry in tgtShards.
func (s *shardSizes) lightest(tgtShards []string, size int64) string {
	return slices.MinFunc(tgtShards, func(a, b string) int {
		bySize := cmp.Compare(s.sizes[a], s.sizes[b])
		byCount := cmp.Compare(s.counts[a], s.counts[b])

		if size > 0 {
			return cmp.Or(bySize, byCount)
		}

		return cmp.Or(byCount, bySize)
	})
}

// reconcile replaces the reservation assignLargestFirst made for a collection
// with where its chunks actually are. actual is index-aligned with assignment;
// a nil actual, or an empty entry, means the owner is unknown and the
// reservation is only released.
func (s *shardSizes) reconcile(chunkSizes []int64, assignment, actual []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, dst := range assignment {
		var got string
		if i < len(actual) {
			got = actual[i]
		}

		if got == dst {
			continue
		}

		s.sizes[dst] -= chunkSizes[i]
		s.counts[dst]--

		if got != "" {
			s.sizes[got] += chunkSizes[i]
			s.counts[got]++
		}
	}
}

// pairShards maps each source shard to a target shard by pairing the two
// sorted lists index to index. The caller guarantees equal lengths.
func pairShards(srcShards, tgtShards []string) map[string]string {
	src := slices.Clone(srcShards)
	tgt := slices.Clone(tgtShards)
	slices.Sort(src)
	slices.Sort(tgt)

	pairing := make(map[string]string, len(src))
	for i, s := range src {
		pairing[s] = tgt[i]
	}

	return pairing
}
