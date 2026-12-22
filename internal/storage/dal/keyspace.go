package dal

import (
	"encoding/binary"

	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

// Top-level zones define ownership and lifetime of main-store keys. A bucket
// key begins with [ZoneBucket][bucketID BE8]. Cluster keys start directly with
// their cluster zone and sub-prefix.
const (
	// ZoneClusterRetained holds governance and allocation state that must
	// survive a cross-cluster restore.
	ZoneClusterRetained byte = 0x06
	// ZoneClusterTransient holds replicated operation state such as backup
	// jobs. It survives in-cluster recovery and is cleared during cross-cluster
	// restore preparation.
	ZoneClusterTransient byte = 0x07
	// ZoneClusterPersistent holds durable cluster and node state. It survives
	// restart and in-cluster snapshot installation and is cleared and reseeded
	// on cross-cluster restore.
	ZoneClusterPersistent byte = 0x08
	ZoneBucket            byte = 0x09
)

// Bucket zones follow the bucket envelope. Their values are independent of
// the top-level zone numbers.
const (
	BucketZoneAttributes  byte = 0x01
	BucketZoneCache       byte = 0x02
	BucketZonePerLedger   byte = 0x03
	BucketZoneHistory     byte = 0x04
	BucketZoneIdempotency byte = 0x05
	BucketZoneSettings    byte = 0x06
)

// Attribute sub-prefixes (zone 0x01) reuse the canonical attribute codes.
const (
	SubAttrVolume             = attrcode.Volume
	SubAttrMetadata           = attrcode.Metadata
	SubAttrTransaction        = attrcode.Transaction
	SubAttrLedger             = attrcode.Ledger
	SubAttrBoundary           = attrcode.Boundary
	SubAttrReference          = attrcode.Reference
	SubAttrLedgerMetadata     = attrcode.LedgerMetadata
	SubAttrSinkConfig         = attrcode.SinkConfig
	SubAttrNumscriptVersion   = attrcode.NumscriptVersion
	SubAttrNumscriptContent   = attrcode.NumscriptContent
	SubAttrPreparedQuery      = attrcode.PreparedQuery
	SubAttrIndex              = attrcode.Index
	SubAttrAccountIncarnation = attrcode.AccountIncarnation
)

// Cache sub-prefixes (zone 0x02).
// Attribute entries reuse SubAttr* codes: [BucketZoneCache][gen][SubAttr*][U128].
const (
	SubCacheGenMeta byte = 0x00 // [BucketZoneCache][gen][SubCacheGenMeta] → CacheGenerationMeta
	SubCacheMeta    byte = 0xFF // [BucketZoneCache][SubCacheMeta] → CacheSnapshotMeta (global)
)

// Per-ledger sub-prefixes (zone 0x03).
const (
	SubPLReversions       byte = 0x01
	SubPLPreparedQuery    byte = 0x02
	SubPLMirrorSourceHead byte = 0x03
	SubPLMirrorStatus     byte = 0x04
	// 0x05 identifies retired mirror cursor rows.
	SubPLKV byte = 0x06
)

// History sub-prefixes (zone 0x04).
const (
	SubHistoryLog       byte = 0x01
	SubHistoryAudit     byte = 0x02
	SubHistoryAuditItem byte = 0x03 // [BucketZoneHistory][SubHistoryAuditItem][audit_seq BE 8][order_idx BE 4] → AuditItem
	// History sub-prefix 0x04 is reserved (former applied-proposal journal).
)

// Idempotency sub-prefixes (zone 0x05).
const (
	SubIdempKeys    byte = 0x01
	SubIdempTimeIdx byte = 0x02
)

// CurrentStorageSchemaVersion fences account incarnations, the signing-key row,
// the audit hash, the removed incremental backup Raft order, and bucket keys.
const CurrentStorageSchemaVersion uint32 = 5

// Bucket settings sub-prefixes (inside BucketZoneSettings).
const (
	SubBucketLedgerInfo byte = 0x03
	// SubBucketSigningKey stores a length-framed algorithm, public key and parent.
	SubBucketSigningKey              byte = 0x04
	SubBucketSigningConfig           byte = 0x05
	SubBucketSinkCursor              byte = 0x06
	SubBucketSinkStatus              byte = 0x08
	SubBucketMaintenanceMode         byte = 0x09
	SubBucketQueryCheckpoint         byte = 0x0A
	SubBucketNextQueryCheckpointID   byte = 0x0B
	SubBucketQueryCheckpointSchedule byte = 0x0D
	// SubBucketLastIdempotencyEvictionCutoff is the replicated high-water
	// scan horizon in wall-clock microseconds. The preload gate uses it
	// as a skip hint before consulting the in-memory idempotency map.
	SubBucketLastIdempotencyEvictionCutoff byte = 0x14
	// SubBucketAuditKey is the Raft-initialized secret for this journal. It
	// stays with the bucket in a checkpoint or cross-cluster restore.
	SubBucketAuditKey byte = 0x15
)

// Cluster-retained sub-prefixes (ZoneClusterRetained).
const (
	SubGlobLastAppliedTimestamp byte = 0x02
	SubGlobEventsConfig         byte = 0x07 // Legacy sink configuration, for store diagnostics.
	SubGlobClusterConfig        byte = 0x0E
	SubGlobNextLedgerID         byte = 0x10
	SubGlobClusterPolicy        byte = 0x13
	SubGlobCapabilityState      byte = 0x18
)

// Cluster-persistent sub-prefixes (ZoneClusterPersistent).
const (
	SubGlobLastAppliedIndex byte = 0x01
	// SubGlobPersistedConfig is the boot-validation anchor. Bootstrap also
	// detects the older anchor written directly under ZoneClusterRetained.
	SubGlobPersistedConfig byte = 0x0C
	SubGlobBloom           byte = 0x0F
	// SubGlobPeers stores the peer directory keyed by Raft node ID.
	SubGlobPeers byte = 0x11
	// SubGlobRemovedMembers stores retired members keyed by Raft node and
	// instance IDs. Membership apply commits it with deletion of the peer.
	SubGlobRemovedMembers byte = 0x12
	// SubGlobBloomProjectionSeal records a successful full projection scan.
	SubGlobBloomProjectionSeal byte = 0x16
	// SubGlobForceRemoveIntent records a leader-local membership recovery intent.
	SubGlobForceRemoveIntent byte = 0x19
)

// ClusterTransient sub-prefixes (zone 0x07).
const (
	// SubTransientBackupJob holds active backup jobs keyed by
	// destination_key. The destination_key is canonicalised so two
	// requests targeting byte-equal destinations land on the same slot
	// (mutual exclusion).
	// [ZoneClusterTransient][SubTransientBackupJob][destination_key] → BackupJob proto.
	SubTransientBackupJob byte = 0x01
	// SubTransientBackupJobHistory keeps terminal backup records
	// (Complete / Fail). Sorted by completion applied-index so callers
	// can read the most recent N entries in O(1) seek; the destination
	// key suffix breaks ties when two jobs terminate at the same applied
	// index.
	// [ZoneClusterTransient][SubTransientBackupJobHistory][completed_at_index BE 8][destination_key] → BackupJob proto.
	SubTransientBackupJobHistory byte = 0x02
	// SubTransientDrainState is the first Raft-ordered shutdown barrier.
	// It survives in-cluster recovery/snapshot sync and is cleared when a
	// backup is restored into a different cluster.
	SubTransientDrainState byte = 0x03
	// Published checkpoint metadata is technical cluster state. It is removed
	// by cross-cluster restore, unlike the checkpoint's business data.
	SubTransientBackupPublishedDestination byte = 0x04
	// 0x05 was used for the duplicate per-node backup publication record.
)

// AppendBucketPrefix appends the storage envelope for the given bucket.
func AppendBucketPrefix(dst []byte, bucketID uint64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, ZoneBucket), bucketID)
}

// DefaultBucketKey encodes a main-store key or prefix in the default bucket's layout.
// For an exclusive scan bound, call PrefixUpperBound on the encoded prefix.
func DefaultBucketKey(key ...byte) []byte {
	encoded := make([]byte, 0, BucketPrefixSize+len(key))

	return append(AppendBucketPrefix(encoded, InitialBucketID), key...)
}

// StripBucketPrefix strips the bucket envelope for main-store key decoding.
func StripBucketPrefix(key []byte) []byte {
	if len(key) > BucketPrefixSize && key[0] == ZoneBucket {
		return key[BucketPrefixSize:]
	}

	return key
}

// DefaultBucketZoneUpperBound returns the exclusive bound for a zone and
// sub-prefix inside the default bucket.
func DefaultBucketZoneUpperBound(zone, sub byte) []byte {
	return PrefixUpperBound(DefaultBucketKey(zone, sub))
}
