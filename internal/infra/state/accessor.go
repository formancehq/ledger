package state

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// readable is the constraint every cache-attribute value type must
// satisfy to back a rawAccessor. `comparable` so the typed-nil sentinel
// (MirrorPreload's bloom-confirmed-absent marker) can be detected via
// `v == zeroV` — wrapping in `any(v)` keeps the dynamic type and never
// compares nil. AsReader returns the per-kind Reader view; the generated
// receiver is nil-safe so a hit Get can call it unconditionally.
type readable[R any] interface {
	comparable
	AsReader() R
}

// accessorKey is the combined constraint for the per-attribute key K:
// comparable + AppendBytes (so attributes.DerivedKeyStore can serialize
// the key into Pebble form) + Bytes() (so the gate can hash the
// canonical lookup form). Every domain key type (LedgerKey, VolumeKey,
// MetadataKey, …) satisfies it.
type accessorKey interface {
	attributes.Key
	Bytes() []byte
}

// rawAccessor wraps a generic attributes.DerivedKeyStore and exposes it
// as a processing.Accessor with no coverage gate. Used by the bare
// *WriteSet for recovery, technical updates, and tests.
//
// Get normalises every miss to (zero R, domain.ErrNotFound) — matching
// the documented Scope contract — and surfaces hits as (R, nil).
// "Miss" covers two sources: a tombstone / fall-through that the
// DerivedKeyStore already reports as ErrNotFound, AND a present cache
// entry holding a typed-nil value (MirrorPreload writes this when
// bloom-confirms-absent; see cache_snapshotter.go protoSnapshotSlot
// MirrorPreload). Without the second normalisation, callers that read
// strictly via `if err != nil` would dereference a nil Reader and panic.
type rawAccessor[K accessorKey, V readable[R], R any] struct {
	store *attributes.DerivedKeyStore[K, V]
}

func newRawAccessor[K accessorKey, V readable[R], R any](store *attributes.DerivedKeyStore[K, V]) *rawAccessor[K, V, R] {
	return &rawAccessor[K, V, R]{store: store}
}

func (a *rawAccessor[K, V, R]) Get(key K) (R, error) {
	v, err := a.store.Get(key)
	if err != nil {
		var zero R

		return zero, err
	}

	// Typed-nil entry: MirrorPreload's bloom-confirmed-absent signal
	// (see protoSnapshotSlot.MirrorPreload). The KeyStore returns
	// (nil V, nil err), not ErrNotFound — normalise to the documented
	// miss form so callers can use the uniform errors.Is(err, ErrNotFound)
	// pattern. Compare against V's zero value (not `any(v) == nil`)
	// because wrapping a typed-nil pointer in an interface yields a
	// non-nil interface — the dynamic type descriptor masks the nil.
	var zeroV V
	if v == zeroV {
		var zero R

		return zero, domain.ErrNotFound
	}

	return v.AsReader(), nil
}

func (a *rawAccessor[K, V, R]) Put(key K, value V) {
	a.store.Put(key, value)
}

func (a *rawAccessor[K, V, R]) Delete(key K) error {
	a.store.Delete(key)

	return nil
}

// gatedAccessor decorates an inner processing.Accessor with the per-scope
// coverage gate. Get and Delete both check CheckCoverage(sub, key.Bytes())
// before delegating — every FSM hot-path read AND deletion is bound to
// admission's declared preload set (invariants #6, #9). Get also fails with
// domain.ErrStaleInputsResolution when it finds a key the order expected
// absent. Put is not gated
// because in-batch writes to keys admission did not preload are still
// covered by the batch's own mutation overlay (Derived) and never race
// with the cache-mem/disk equality invariant that strict tombstoning guards.
type gatedAccessor[K accessorKey, V any, R any] struct {
	processing.Accessor[K, V, R]

	g   *gatedScope
	sub byte
}

func newGatedAccessor[K accessorKey, V any, R any](inner processing.Accessor[K, V, R], g *gatedScope, sub byte) *gatedAccessor[K, V, R] {
	return &gatedAccessor[K, V, R]{Accessor: inner, g: g, sub: sub}
}

func (a *gatedAccessor[K, V, R]) Get(key K) (R, error) {
	var zero R
	if err := a.g.CheckCoverage(a.sub, key); err != nil {
		return zero, err
	}
	if err := a.checkAccountIncarnationCoverage(key); err != nil {
		var zero R

		return zero, err
	}

	return a.Accessor.Get(key)
}

func (a *gatedAccessor[K, V, R]) Delete(key K) error {
	if err := a.g.CheckCoverage(a.sub, key); err != nil {
		return err
	}
	if err := a.checkAccountIncarnationCoverage(key); err != nil {
		return err
	}

	return a.Accessor.Delete(key)
}

func (a *gatedAccessor[K, V, R]) checkAccountIncarnationCoverage(key K) error {
	switch accountKey := any(key).(type) {
	case domain.VolumeKey:
		return a.g.CheckCoverage(dal.SubAttrAccountIncarnation, accountKey.AccountKey)
	case domain.MetadataKey:
		return a.g.CheckCoverage(dal.SubAttrAccountIncarnation, accountKey.AccountKey)
	default:
		return nil
	}
}
