package attributes

import "encoding/binary"

// MakeIncarnationCacheKey binds a volume or metadata attribute to its owner
// and birth, including legacy birth zero. Primary keys and Bloom hashes
// retain their address-based identity.
func MakeIncarnationCacheKey(owner IDWithTag, birth uint64, attribute IDWithTag) IDWithTag {
	var key [1 + 16 + 8 + 8 + 16 + 8]byte
	key[0] = 0x02
	copy(key[1:17], owner.ID[:])
	binary.BigEndian.PutUint64(key[17:25], owner.Tag)
	binary.BigEndian.PutUint64(key[25:33], birth)
	copy(key[33:49], attribute.ID[:])
	binary.BigEndian.PutUint64(key[49:57], attribute.Tag)

	return KeyIdentity(key[:])
}
