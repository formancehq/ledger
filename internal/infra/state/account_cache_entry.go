package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AccountCacheEntry adapts a cache of account values to the payloads consumed
// by order processing. The owner resolver reads the proposal's covered view.
type AccountCacheEntry[K attributes.Key, V any] struct {
	store     *attributes.KeyStore[K, attributes.AccountValue[V]]
	cache     *cache.AttributeCache[attributes.AccountValue[V]]
	cacheType byte
}

func newAccountCacheEntry[K attributes.Key, V any](ac *cache.AttributeCache[attributes.AccountValue[V]], attrCode byte) *AccountCacheEntry[K, V] {
	return &AccountCacheEntry[K, V]{
		store:     attributes.NewKeyStore[K, attributes.AccountValue[V]](ac),
		cache:     ac,
		cacheType: attrCode,
	}
}

func (c *AccountCacheEntry[K, V]) KeyStore() *attributes.KeyStore[K, attributes.AccountValue[V]] {
	return c.store
}

func (c *AccountCacheEntry[K, V]) derive(resolveBirth func(K) (kv.Optional[uint64], error)) *attributes.DerivedKeyStore[K, V] {
	return attributes.NewDerivedKeyStoreWithAccess(
		func(key K, canonical []byte) (payload V, id attributes.U128, err error) {
			birth, err := resolveBirth(key)
			if err != nil {
				return payload, id, err
			}
			if !birth.IsDefined() {
				return payload, id, domain.ErrNotFound
			}
			value, id, err := c.store.GetMatching(canonical, accountBirthMatches[V](birth))

			return value.Payload, id, err
		},
		func(key K, canonical []byte, payload V) (kv.Optional[V], attributes.IDWithTag, error) {
			birth, err := resolveBirth(key)
			if err != nil {
				return kv.None[V](), attributes.IDWithTag{}, err
			}
			value := attributes.AccountValue[V]{Payload: payload, Birth: birth}
			old, id, err := c.store.PutMatching(canonical, value, accountBirthMatches[V](birth))
			if old.IsDefined() {
				return kv.Some(old.Value().Payload), id, err
			}

			return kv.None[V](), id, err
		},
		func(key K, canonical []byte) (attributes.U128, uint64, error) {
			birth, err := resolveBirth(key)
			if err != nil {
				return attributes.U128{}, 0, err
			}

			return c.store.TombstoneMatching(canonical, attributes.AccountValue[V]{Birth: birth}, accountBirthMatches[V](birth))
		},
	)
}

func accountBirthMatches[V any](birth kv.Optional[uint64]) func(attributes.AccountValue[V]) bool {
	return func(value attributes.AccountValue[V]) bool {
		return value.Birth == birth
	}
}

// writeRow mirrors the Gen0 entry installed by the current WriteSet. It reads
// the birth from that exact value, including when a volume purge closed its owner.
func (c *AccountCacheEntry[K, V]) writeRow(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64, deleted bool, raw []byte) error {
	entry, found := c.cache.Gen0().Get(id)
	if !found || entry.Tag != tag || entry.Deleted != deleted {
		return fmt.Errorf("account cache invariant: missing merged Gen0 entry for attribute 0x%x key %s", c.cacheType, id.Hex())
	}

	return writeCacheRaw(batch, genByte, c.cacheType, id, tag, deleted, raw, entry.Data.Birth)
}

// tombstoneCacheOnly replaces a volume update with an absence marker for the
// same birth. This only touches Gen0 and its persisted cache mirror.
func (c *AccountCacheEntry[K, V]) tombstoneCacheOnly(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64) error {
	gen0 := c.cache.Gen0()
	entry, found := gen0.Get(id)
	if !found || entry.Tag != tag {
		return fmt.Errorf("account cache invariant: missing Gen0 volume update for key %s", id.Hex())
	}
	var zero V
	entry.Data.Payload = zero
	entry.Deleted = true
	gen0.Put(id, entry)

	return writeCacheTombstone(batch, genByte, c.cacheType, id, tag, entry.Data.Birth)
}
