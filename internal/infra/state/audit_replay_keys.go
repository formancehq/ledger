package state

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/blockedbloom"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// auditReplayKeys adds scratch-store read-through to a replay-only overlay
// backend. It is the sole user of these filters. They start empty, just like
// the scratch store, and retain every successful Put across cache rotations.
type auditReplayKeys[K attributes.Key, V proto.Message] struct {
	*attributes.KeyStore[K, V]

	hasher       attributes.KeyHasher
	store        dal.PebbleGetter
	attr         *attributes.Attribute[V]
	written      *blockedbloom.Filter
	loadOldOnPut bool
	scratch      []byte
}

func newAuditReplayKeyStore[K attributes.Key, V proto.Message](
	entry *CacheAwareEntry[K, V],
	store dal.PebbleGetter,
	loadOldOnPut bool,
	bloomBytes uint64,
) *auditReplayKeys[K, V] {
	keys := &auditReplayKeys[K, V]{
		KeyStore:     entry.KeyStore(),
		store:        store,
		attr:         entry.Attr(),
		loadOldOnPut: loadOldOnPut,
	}
	if bloomBytes != 0 {
		// In the blocked filter one hash word selects the block; the
		// remaining three probes set bits within that block.
		keys.written = blockedbloom.New(bloomBytes*8, 4)
	}

	return keys
}

// readThrough is called only on a true cache miss. An existing entry,
// including a tombstone or a collision, always takes precedence over disk.
func (s *auditReplayKeys[K, V]) readThrough(canonical []byte, id attributes.U128, tag uint64) (V, bool, error) {
	var zero V
	if s.written != nil && !s.written.Has(tag) {
		return zero, false, nil
	}
	value, err := s.attr.Get(s.store, canonical)
	if err != nil {
		return zero, false, err
	}
	if any(value) == nil || !value.ProtoReflect().IsValid() {
		return zero, false, nil
	}
	s.M.Put(id, attributes.Entry[V]{Tag: tag, Data: value})

	return value, true, nil
}

func (s *auditReplayKeys[K, V]) loadOnMiss(canonical []byte, id attributes.U128, tag uint64) error {
	if _, ok := s.M.Get(id); ok {
		return nil
	}
	_, _, err := s.readThrough(canonical, id, tag)

	return err
}

func (s *auditReplayKeys[K, V]) Get(canonical []byte) (V, attributes.U128, error) {
	id, tag := s.hasher.MakeKey(canonical)
	if entry, ok := s.M.Get(id); ok {
		if entry.Tag != tag {
			return s.KeyStore.Get(canonical)
		}
		if entry.Deleted {
			var zero V

			return zero, id, domain.ErrNotFound
		}

		return entry.Data, id, nil
	}

	value, found, err := s.readThrough(canonical, id, tag)
	if err == nil && !found {
		err = domain.ErrNotFound
	}

	return value, id, err
}

func (s *auditReplayKeys[K, V]) GetKey(key K) (V, attributes.U128, error) {
	s.scratch = key.AppendBytes(s.scratch[:0])

	return s.Get(s.scratch)
}

func (s *auditReplayKeys[K, V]) Put(canonical []byte, value V) (kv.Optional[V], attributes.IDWithTag, error) {
	if s.loadOldOnPut {
		id, tag := s.hasher.MakeKey(canonical)
		if err := s.loadOnMiss(canonical, id, tag); err != nil {
			return kv.None[V](), attributes.IDWithTag{}, err
		}
	}
	old, key, err := s.KeyStore.Put(canonical, value)
	if err == nil && s.written != nil {
		s.written.Add(key.Tag)
	}

	return old, key, err
}

func (s *auditReplayKeys[K, V]) Tombstone(canonical []byte) (attributes.U128, uint64, error) {
	id, tag := s.hasher.MakeKey(canonical)
	if err := s.loadOnMiss(canonical, id, tag); err != nil {
		return id, tag, err
	}

	return s.KeyStore.Tombstone(canonical)
}

// newAuditReplayDerivedRegistry wires read-through only into the audit
// replayer's WriteSet. NewDerivedRegistry continues to use in-memory KeyStores.
func newAuditReplayDerivedRegistry(reg *StateRegistry, store *dal.Store, config AuditReplayConfig) *DerivedRegistry {
	return &DerivedRegistry{
		Volumes:           newAuditReplayDerivedKeys(reg.Volumes, store, true, config.VolumeBloomBytes),
		AccountMetadata:   newAuditReplayDerivedKeys(reg.AccountMetadata, store, false, config.AccountMetadataBloomBytes),
		Idempotency:       NewDerivedIdempotencyStore(reg.Idempotency),
		References:        newAuditReplayDerivedKeys(reg.References, store, false, config.ReferenceBloomBytes),
		Ledgers:           newAuditReplayDerivedKeys(reg.Ledgers, store, false, config.OtherBloomBytes),
		Boundaries:        newAuditReplayDerivedKeys(reg.Boundaries, store, false, config.OtherBloomBytes),
		SinkConfigs:       newAuditReplayDerivedKeys(reg.SinkConfigs, store, false, config.OtherBloomBytes),
		NumscriptVersions: newAuditReplayDerivedKeys(reg.NumscriptVersions, store, false, config.OtherBloomBytes),
		Transactions:      newAuditReplayDerivedKeys(reg.Transactions, store, false, config.TransactionBloomBytes),
		NumscriptContents: newAuditReplayDerivedKeys(reg.NumscriptContents, store, false, config.OtherBloomBytes),
		PreparedQueries:   newAuditReplayDerivedKeys(reg.PreparedQueries, store, false, config.OtherBloomBytes),
		LedgerMetadata:    newAuditReplayDerivedKeys(reg.LedgerMetadata, store, false, config.OtherBloomBytes),
		Indexes:           newAuditReplayDerivedKeys(reg.Indexes, store, false, config.OtherBloomBytes),
		parent:            reg,
	}
}

func newAuditReplayDerivedKeys[K attributes.Key, V proto.Message](
	entry *CacheAwareEntry[K, V],
	store *dal.Store,
	loadOldOnPut bool,
	bloomBytes uint64,
) *attributes.DerivedKeyStore[K, V] {
	return attributes.NewDerivedKeyStoreWithBackend[K](newAuditReplayKeyStore(entry, store, loadOldOnPut, bloomBytes))
}
