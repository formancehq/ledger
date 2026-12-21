package attributes

import (
	"encoding/binary"

	"github.com/formancehq/ledger/v3/internal/pkg/kv"
)

// LegacyIncarnationCacheKey locates rows written before account births moved
// into the cache value. Those rows remain readable until rotation retires them.
func LegacyIncarnationCacheKey(attribute IDWithTag, birth uint64) IDWithTag {
	var key [1 + 8 + 16 + 8]byte
	key[0] = 0x03
	binary.BigEndian.PutUint64(key[1:9], birth)
	copy(key[9:25], attribute.ID[:])
	binary.BigEndian.PutUint64(key[25:33], attribute.Tag)

	return KeyIdentity(key[:])
}

// LookupAccountEntry checks one cache generation for a particular account
// birth. The expected tag corresponds to the slot that was found, including
// the legacy slot during forward recovery. A tag mismatch is reported to the
// caller even when the colliding canonical entry has a different birth.
func LookupAccountEntry[T any](store kv.KV[U128, Entry[T]], key IDWithTag, birth uint64) (Entry[T], uint64, bool) {
	if entry, ok := store.Get(key.ID); ok && (entry.Tag != key.Tag || entry.HasBirth && entry.BirthSequence == birth) {
		return entry, key.Tag, true
	}
	legacy := LegacyIncarnationCacheKey(key, birth)
	if entry, ok := store.Get(legacy.ID); ok && !entry.HasBirth {
		return entry, legacy.Tag, true
	}

	return Entry[T]{}, key.Tag, false
}
