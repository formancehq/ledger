package dal

import "encoding/binary"

// AppendBucketPrefix appends the storage envelope for the given bucket.
func AppendBucketPrefix(dst []byte, bucketID uint64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, ZoneBucket), bucketID)
}

// MainKey encodes a main-store key or prefix in the default bucket's layout.
// For an exclusive scan bound, call PrefixUpperBound on the encoded prefix.
func MainKey(key ...byte) []byte {
	if len(key) == 0 || !bucketOwned(key[0], keySubzone(key)) {
		return key
	}

	encoded := make([]byte, 0, BucketPrefixSize+len(key))

	return append(AppendBucketPrefix(encoded, InitialBucketID), key...)
}

// MainKeyBody strips the bucket envelope for main-store key decoding.
func MainKeyBody(key []byte) []byte {
	if len(key) > BucketPrefixSize && key[0] == ZoneBucket {
		return key[BucketPrefixSize:]
	}

	return key
}

func keySubzone(key []byte) byte {
	if len(key) > 1 {
		return key[1]
	}

	return 0
}

func bucketOwned(zone, sub byte) bool {
	switch zone {
	case ZoneAttributes, ZoneCache, ZonePerLedger, ZoneHistory, ZoneIdempotency:
		return true
	case ZoneGlobal:
		switch sub {
		case SubGlobLedgerInfo, SubGlobSigningKey, SubGlobSigningConfig,
			SubGlobSinkCursor, SubGlobSinkStatus, SubGlobMaintenanceMode,
			SubGlobQueryCheckpoint, SubGlobNextQueryCheckpointID, SubGlobQueryCheckpointSchedule,
			SubGlobLastIdempotencyEvictionCutoff, SubGlobAuditKey:
			return true
		}
	}

	return false
}
