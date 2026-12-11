package cache

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// u128Hash extracts the low 64 bits of a U128 for shard selection.
// U128 keys are BLAKE3 hashes, so Lo is uniformly distributed.
func u128Hash(k attributes.U128) uint64 {
	return k.Lo()
}

// newShardedMap creates a ShardedMap keyed by U128 with the standard hash function.
func newShardedMap[T any]() *kv.ShardedMap[attributes.U128, attributes.Entry[T]] {
	return kv.NewShardedMap[attributes.U128, attributes.Entry[T]](u128Hash)
}

// AttributeCache is a dual-generation cache for attribute values.
// It uses atomic.Pointer for Gen0/Gen1 backed by kv.ShardedMap (64 shards
// with per-shard RWMutex). Readers (Get, Lookup, CheckCache) take a shared
// RLock on a single shard — no interface boxing, no heap allocation for U128 keys.
// Writers (Put, Del) are called only from the FSM goroutine.
// Only Rotate needs synchronization, which is done by the FSM goroutine
// under Cache.mu — no contention with admission goroutines.
type AttributeCache[T any] struct {
	gen0      atomic.Pointer[kv.ShardedMap[attributes.U128, attributes.Entry[T]]]
	gen1      atomic.Pointer[kv.ShardedMap[attributes.U128, attributes.Entry[T]]]
	Cache     *Cache
	cacheType string
}

func (a *AttributeCache[T]) Gen0() *kv.ShardedMap[attributes.U128, attributes.Entry[T]] {
	return a.gen0.Load()
}

func (a *AttributeCache[T]) Gen1() *kv.ShardedMap[attributes.U128, attributes.Entry[T]] {
	return a.gen1.Load()
}

// Get returns the entry for k, falling back to Gen1 when Gen0 misses.
//
// The gen0 → gen1 fallback is safe under the FSM's coverage gate
// (invariant #9): every read the apply path performs goes through
// Scope.GetX with an admission-declared preload, so the fallback can
// only surface keys the proposer explicitly authorized. Reads on
// undeclared keys are rejected at the gate before ever reaching Get.
//
// Callers that need to distinguish Gen0 from Gen1 explicitly (e.g.
// MirrorPreload's gen1-wins seed decision, snapshot persistence) use the
// Gen0() / Gen1() accessors.
func (a *AttributeCache[T]) Get(k attributes.U128) (attributes.Entry[T], bool) {
	if v, ok := a.gen0.Load().Get(k); ok {
		return v, true
	}

	return a.gen1.Load().Get(k)
}

func (a *AttributeCache[T]) Put(k attributes.U128, v attributes.Entry[T]) {
	a.gen0.Load().Put(k, v)
}

func (a *AttributeCache[T]) Size() uint64 {
	return a.gen0.Load().Size() + a.gen1.Load().Size()
}

func (a *AttributeCache[T]) Iter() iter.Seq2[attributes.U128, attributes.Entry[T]] {
	return func(yield func(attributes.U128, attributes.Entry[T]) bool) {
		for k, v := range a.gen0.Load().Iter() {
			if !yield(k, v) {
				return
			}
		}

		for k, v := range a.gen1.Load().Iter() {
			if !yield(k, v) {
				return
			}
		}
	}
}

// Rotate performs a generation rotation: Gen1 is replaced by Gen0,
// and Gen0 is replaced by a new empty ShardedMap.
// Called only from the FSM goroutine under Cache.mu.
func (a *AttributeCache[T]) Rotate() {
	old := a.gen0.Load()
	a.gen1.Store(old)
	a.gen0.Store(newShardedMap[T]())
}

// Reset clears all data in both generations.
func (a *AttributeCache[T]) Reset() {
	a.gen0.Store(newShardedMap[T]())
	a.gen1.Store(newShardedMap[T]())
}

// CacheStatus describes the result of checking a key against the dual-generation cache.
type CacheStatus int

const (
	// CacheHit means the key is in cache somewhere within the reachable
	// horizon (Gen0 hit now, or Gen1 hit that AttributeCache.Get's gen0→gen1
	// fallback will surface at apply). No Pebble read is required. The
	// coverage_bits gate (invariant #9) bounds the FSM's read horizon to
	// admission's declared preload set, so the fallback can only reach
	// keys the proposer explicitly authorized. Admission therefore does
	// not need to distinguish "already in Gen0" from "Gen1-only".
	CacheHit CacheStatus = iota
	// CacheMiss means the key is not in cache at all — a full preload
	// from store is needed.
	CacheMiss
	// CacheUnreachable means the target index is 2+ generations ahead of the
	// current FSM-applied generation: any preload value computed now would be
	// invalidated by the rotations that must run before apply (gen0 -> gen1 ->
	// discarded). The admission cannot guarantee that the proposal will read a
	// consistent cache horizon, so the order must be rejected and re-admitted
	// once the FSM apply has caught up. This is an operational signal — under
	// a correctly tuned rotation threshold and a healthy apply rate it should
	// not occur.
	CacheUnreachable
)

// CheckCache determines whether a key will survive in cache until the future raft
// index `at`, or is a full miss.
//
// The cache uses a dual-generation system where:
// - Gen0 contains data from the current generation
// - Gen1 contains data from the previous generation
// - On rotation: Gen1 is discarded, Gen0 becomes Gen1, new Gen0 is created
//
// The `at` parameter comes from the Node's IndexTracker, which accurately tracks
// all Raft index consumers (proposals, no-ops, config changes). This ensures the
// predicted generation matches the actual Raft index progression.
//
// This method only takes a brief shared RLock on a single shard.
// CheckCache determines whether a key will survive in cache until the future
// raft index `at`. Takes a read lock on the cache to ensure a consistent view
// of currentGeneration and the gen0/gen1 data during the check.
func (a *AttributeCache[T]) CheckCache(at uint64, k attributes.U128) CacheStatus {
	a.Cache.mu.RLock()
	defer a.Cache.mu.RUnlock()

	// Threshold + currentGeneration are read INSIDE the RLock so a concurrent
	// ResetWithThreshold (write-lock holder) cannot bump one between our
	// reads and leave us with a (threshold=old, currentGeneration=new)
	// snapshot. Such a torn view would classify a valid admission as
	// CacheUnreachable during the threshold-change transition window.
	//
	// threshold > 0 is a cluster-wide invariant: cache.New rejects 0 and
	// ResetWithThreshold panics on 0 — no legitimate call path can observe
	// threshold=0 here.
	threshold := a.Cache.GenerationThreshold()
	actualGeneration := a.Cache.currentGeneration.Load()
	futureGeneration := Gen(at, threshold)

	// Stale-behind build: an admission build sampled `at` before the FSM
	// applied entries past that index, so its `at` maps to a generation the
	// FSM has already left behind. Not a horizon violation — the higher-level
	// staleness guard (checkStaleProposal / AcquireProposalGuard) will
	// reject or rebuild. Report CacheMiss so the caller loads from store and
	// the concurrent apply resolves the outcome; do NOT let the uint64
	// subtraction underflow into the CacheUnreachable default branch.
	if futureGeneration < actualGeneration {
		return CacheMiss
	}

	switch futureGeneration - actualGeneration {
	case 0:
		// Same generation — no rotation expected before apply. Either
		// gen holds the key: the FSM apply path reads via Get which
		// falls back to Gen1, so the caller only needs to know "in
		// cache anywhere".
		if _, ok := a.gen0.Load().Get(k); ok {
			return CacheHit
		}

		if _, ok := a.gen1.Load().Get(k); ok {
			return CacheHit
		}

		return CacheMiss
	case 1:
		// Next generation — one rotation expected before apply. Rotation
		// moves old Gen0 into new Gen1 and empties new Gen0; old Gen1 is
		// discarded.
		//
		// If Gen0 has the key now, post-rotation it sits in new Gen1 only.
		// Get's gen0→gen1 fallback still surfaces it (and lazy Del promotes
		// on tombstone if the handler deletes).
		if _, ok := a.gen0.Load().Get(k); ok {
			return CacheHit
		}

		// If Gen0 lacks the key, the entry (if it exists) lives in old
		// Gen1 which rotation will discard — no promote can save it.
		// Fall through to CacheMiss so the caller loads from store.
		return CacheMiss
	default:
		// 2+ generations ahead — any preload value computed now would be
		// rotated out (gen0 -> gen1 -> discarded) before apply. Signal an
		// unreachable horizon so admission can reject the proposal with a
		// transient error; the client retries and admission re-admits with
		// a fresh prediction once the FSM apply has caught up.
		return CacheUnreachable
	}
}

func newAttributeCache[T any](cache *Cache, cacheType string) *AttributeCache[T] {
	ac := &AttributeCache[T]{
		Cache:     cache,
		cacheType: cacheType,
	}
	ac.gen0.Store(newShardedMap[T]())
	ac.gen1.Store(newShardedMap[T]())

	return ac
}

// CacheOps is the non-generic interface satisfied by every AttributeCache[T].
// It captures the mechanical operations that are identical for every attribute
// type, allowing Cache to iterate over all caches in a single loop instead of
// repeating per-type calls.
type CacheOps interface {
	Rotate()
	Reset()
	Size() uint64
}

type Cache struct {
	mu                  sync.RWMutex
	Volumes             *AttributeCache[*raftcmdpb.VolumePair]
	AccountMetadata     *AttributeCache[*ledgerpb.MetadataValue]
	References          *AttributeCache[*commonpb.TransactionReferenceValue]
	Ledgers             *AttributeCache[*ledgerpb.LedgerInfo]
	Boundaries          *AttributeCache[*raftcmdpb.LedgerBoundaries]
	Transactions        *AttributeCache[*commonpb.TransactionState]
	SinkConfigs         *AttributeCache[*ledgerpb.SinkConfig]
	NumscriptVersions   *AttributeCache[*commonpb.NumscriptVersionValue]
	ret.NumscriptContents = newAttributeCache[*ledgerpb.NumscriptInfo](ret, "numscript_contents")
	ret.PreparedQueries = newAttributeCache[*ledgerpb.PreparedQuery](ret, "prepared_queries")
	ret.LedgerMetadata = newAttributeCache[*ledgerpb.MetadataValue](ret, "ledger_metadata")
	ret.Indexes = newAttributeCache[*ledgerpb.Index](ret, "indexes")
	ret.AccountIncarnations = newAttributeCache[*commonpb.AccountIncarnation](ret, "account_incarnations")
