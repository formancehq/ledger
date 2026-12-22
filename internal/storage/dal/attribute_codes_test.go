package dal_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// TestAttributeCodesUnique ensures no two attribute codes share the same byte value.
// This prevents silent key collisions if a new code is added carelessly.
func TestAttributeCodesUnique(t *testing.T) {
	t.Parallel()

	codes := map[byte]string{
		dal.SubAttrVolume:           "Volume",
		dal.SubAttrMetadata:         "Metadata",
		dal.SubAttrReference:        "Reference",
		dal.SubAttrLedger:           "Ledger",
		dal.SubAttrBoundary:         "Boundary",
		dal.SubAttrTransaction:      "Transaction",
		dal.SubAttrSinkConfig:       "SinkConfig",
		dal.SubAttrNumscriptVersion: "NumscriptVersion",
		dal.SubAttrNumscriptContent: "NumscriptContent",
		dal.SubAttrPreparedQuery:    "PreparedQuery",
		dal.SubAttrLedgerMetadata:   "LedgerMetadata",
	}

	// If two codes mapped to the same byte, the map would silently keep only the last one.
	// Verify by checking the expected count.
	require.Len(t, codes, 11, "duplicate attribute code detected — map collapsed two entries with the same byte value")
}

// Zone numbers are unique within each key scope.
func TestZonePrefixesUnique(t *testing.T) {
	t.Parallel()

	bucketZones := map[byte]string{
		dal.BucketZoneAttributes:  "Attributes",
		dal.BucketZoneCache:       "Cache",
		dal.BucketZonePerLedger:   "PerLedger",
		dal.BucketZoneHistory:     "History",
		dal.BucketZoneIdempotency: "Idempotency",
		dal.BucketZoneSettings:    "Settings",
	}
	clusterZones := map[byte]string{
		dal.ZoneClusterRetained:   "ClusterRetained",
		dal.ZoneClusterTransient:  "ClusterTransient",
		dal.ZoneClusterPersistent: "ClusterPersistent",
		dal.ZoneBucket:            "Bucket envelope",
	}

	require.Len(t, bucketZones, 6, "duplicate inner bucket zone")
	require.Len(t, clusterZones, 4, "duplicate top-level zone")
}
