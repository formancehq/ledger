package attributes

import "encoding/binary"

// MakeIncarnationCacheKey identifies one account attribute within one account
// lifetime. birth must be a stable, globally unique sequence assigned when
// the incarnation opens; timestamps cannot provide this uniqueness guarantee.
// Zero identifies a legacy incarnation and preserves its canonical cache ID.
// The returned ID is for the in-memory and 0xFF caches only. Pebble's 0xF1
// attribute key and the Bloom filter continue to use canonical unchanged.
func MakeIncarnationCacheKey(canonical []byte, birth uint64) IDWithTag {
	if birth == 0 {
		id, tag := MakeKey(canonical)

		return IDWithTag{ID: id, Tag: tag}
	}

	// The versioned domain byte prevents this cache identity from aliasing the
	// existing canonical-key hash, even if canonical begins with token bytes.
	buf := make([]byte, 1+8+len(canonical))
	buf[0] = 0x01
	binary.BigEndian.PutUint64(buf[1:9], birth)
	copy(buf[9:], canonical)
	id, tag := MakeKey(buf)

	return IDWithTag{ID: id, Tag: tag}
}
