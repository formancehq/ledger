package attributes

import "encoding/binary"

// MakeIncarnationCacheKey binds a volume or metadata attribute to its birth.
// The attribute identity already includes the ledger and account address.
// Primary keys and Bloom hashes retain their address-based identity.
func MakeIncarnationCacheKey(attribute IDWithTag, birth uint64) IDWithTag {
	var key [1 + 8 + 16 + 8]byte
	key[0] = 0x03
	binary.BigEndian.PutUint64(key[1:9], birth)
	copy(key[9:25], attribute.ID[:])
	binary.BigEndian.PutUint64(key[25:33], attribute.Tag)

	return KeyIdentity(key[:])
}
