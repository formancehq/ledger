package state

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type accountCacheValue[V any] interface {
	snapshotProto
	GetPayload() V
	CacheBirth() *uint64
}

func volumePairValue(payload *raftcmdpb.VolumePair, birth *uint64) *raftcmdpb.VolumePairValue {
	return &raftcmdpb.VolumePairValue{Payload: payload, BirthSequence: birth}
}

func accountMetadataValue(payload *commonpb.MetadataValue, birth *uint64) *raftcmdpb.AccountMetadataValue {
	return &raftcmdpb.AccountMetadataValue{Payload: payload, BirthSequence: birth}
}

// AccountCacheEntry adapts a cache of account values to the payloads consumed
// by order processing. The owner resolver reads the proposal's covered view.
type AccountCacheEntry[K attributes.Key, V any, C accountCacheValue[V]] struct {
	store     *attributes.KeyStore[K, C]
	cache     *cache.AttributeCache[C]
	cacheType byte
	wrap      func(V, *uint64) C
}

func newAccountCacheEntry[K attributes.Key, V any, C accountCacheValue[V]](ac *cache.AttributeCache[C], attrCode byte, wrap func(V, *uint64) C) *AccountCacheEntry[K, V, C] {
	return &AccountCacheEntry[K, V, C]{
		store:     attributes.NewKeyStore[K, C](ac),
		cache:     ac,
		cacheType: attrCode,
		wrap:      wrap,
	}
}

func (c *AccountCacheEntry[K, V, C]) KeyStore() *attributes.KeyStore[K, C] {
	return c.store
}

func (c *AccountCacheEntry[K, V, C]) derive(resolveBirth func(K) (kv.Optional[uint64], error)) *attributes.DerivedKeyStore[K, V] {
	return attributes.NewDerivedKeyStoreWithAccess(
		func(key K, canonical []byte) (payload V, id attributes.U128, err error) {
			entry, id, found, err := c.store.Lookup(canonical)
			if err != nil {
				return payload, id, err
			}
			if !found {
				return payload, id, domain.ErrNotFound
			}
			if entry.Deleted {
				// A live candidate in Gen1 can belong to a different birth.
				// With no such candidate there is no value to validate.
				fallback, ok := c.cache.Gen1().Get(id)
				if !ok || fallback.Deleted {
					return payload, id, domain.ErrNotFound
				}
			}

			birth, err := resolveBirth(key)
			if err != nil {
				return payload, id, err
			}
			if !birth.IsDefined() {
				return payload, id, domain.ErrNotFound
			}
			if matchesAccountBirth(entry.Data, birth) {
				if entry.Deleted {
					return payload, id, domain.ErrNotFound
				}

				return entry.Data.GetPayload(), id, nil
			}

			value, id, err := c.store.GetMatching(canonical, accountBirthMatches[V, C](birth))

			return value.GetPayload(), id, err
		},
		func(key K, canonical []byte, payload V) (kv.Optional[V], attributes.IDWithTag, error) {
			old := kv.None[V]()
			id, err := c.store.PutPrepared(canonical, func(previous attributes.Entry[C], found bool) (value C, err error) {
				birth, err := resolveBirth(key)
				if err != nil {
					return value, err
				}
				if found {
					if matchesAccountBirth(previous.Data, birth) {
						if !previous.Deleted {
							old = kv.Some(previous.Data.GetPayload())
						}
					} else {
						prior, _, err := c.store.GetMatching(canonical, accountBirthMatches[V, C](birth))
						switch {
						case err == nil:
							old = kv.Some(prior.GetPayload())
						case !errors.Is(err, domain.ErrNotFound):
							return value, err
						}
					}
				}

				return c.wrap(payload, optionalCacheBirth(birth)), nil
			})

			return old, id, err
		},
		func(key K, canonical []byte) (attributes.U128, uint64, error) {
			birth, err := resolveBirth(key)
			if err != nil {
				return attributes.U128{}, 0, err
			}

			var zero V

			return c.store.TombstoneMatching(canonical, c.wrap(zero, optionalCacheBirth(birth)), accountBirthMatches[V, C](birth))
		},
	)
}

func optionalCacheBirth(birth kv.Optional[uint64]) *uint64 {
	if birth.IsDefined() {
		return new(birth.Value())
	}

	return nil
}

func matchesAccountBirth(value interface{ CacheBirth() *uint64 }, birth kv.Optional[uint64]) bool {
	stored := value.CacheBirth()
	if stored == nil {
		return !birth.IsDefined()
	}

	return birth.IsDefined() && *stored == birth.Value()
}

func accountBirthMatches[V any, C accountCacheValue[V]](birth kv.Optional[uint64]) func(C) bool {
	return func(value C) bool {
		return matchesAccountBirth(value, birth)
	}
}

// writeRow mirrors the Gen0 entry installed by the current WriteSet. It reads
// the birth from that exact value, including when a volume purge closed its owner.
func (c *AccountCacheEntry[K, V, C]) writeRow(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64, deleted bool, _ []byte) error {
	entry, found := c.cache.Gen0().Get(id)
	if !found || entry.Tag != tag || entry.Deleted != deleted {
		return fmt.Errorf("account cache invariant: missing merged Gen0 entry for attribute 0x%x key %s", c.cacheType, id.Hex())
	}

	return writeCacheProto(batch, genByte, c.cacheType, id, tag, deleted, entry.Data)
}

// tombstoneCacheOnly replaces a volume update with an absence marker for the
// same birth. This only touches Gen0 and its persisted cache mirror.
func (c *AccountCacheEntry[K, V, C]) tombstoneCacheOnly(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64) error {
	gen0 := c.cache.Gen0()
	entry, found := gen0.Get(id)
	if !found || entry.Tag != tag {
		return fmt.Errorf("account cache invariant: missing Gen0 volume update for key %s", id.Hex())
	}
	var zero V
	entry.Data = c.wrap(zero, entry.Data.CacheBirth())
	entry.Deleted = true
	gen0.Put(id, entry)

	return writeCacheProto(batch, genByte, c.cacheType, id, tag, true, entry.Data)
}
