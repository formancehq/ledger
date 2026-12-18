package indexes

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestFormatMetadataValue_Datetime(t *testing.T) {
	t.Parallel()

	// 2024-01-15T10:00:00Z = 1705312800000000 micros. Datetime index keys share
	// the int64 encoding, so the server returns an int_value; the declared type
	// drives RFC3339 rendering.
	intVal := commonpb.NewIntValue(1705312800000000)

	assert.Equal(t,
		"2024-01-15T10:00:00Z",
		formatMetadataValue(intVal, commonpb.MetadataType_METADATA_TYPE_DATETIME),
		"an int_value declared datetime must render as RFC3339")

	assert.Equal(t,
		"1705312800000000",
		formatMetadataValue(intVal, commonpb.MetadataType_METADATA_TYPE_INT64),
		"an int_value declared int64 must render as the raw integer")

	// A self-describing datetime_value renders as RFC3339 regardless of the hint.
	assert.Equal(t,
		"2024-01-15T10:00:00Z",
		formatMetadataValue(commonpb.NewDatetimeValue(1705312800000000), commonpb.MetadataType_METADATA_TYPE_STRING),
		"a datetime_value always renders as RFC3339")
}

func TestResolveInspectIndexAcceptsNamesAndLegacyFlags(t *testing.T) {
	t.Parallel()
	named := NewInspectCommand()
	require.NoError(t, named.Flags().Set("type", "transaction:metadata:external:id"))
	got, err := resolveInspectIndex(named, "ledger")
	require.NoError(t, err)
	require.Equal(t, "external:id", got.GetMetadata().GetKey())
	require.Equal(t, commonpb.TargetType_TARGET_TYPE_TRANSACTION, got.GetMetadata().GetTarget())

	legacy := NewInspectCommand()
	require.NoError(t, legacy.Flags().Set("target", "transaction"))
	require.NoError(t, legacy.Flags().Set("key", "external:id"))
	want, err := resolveInspectIndex(legacy, "ledger")
	require.NoError(t, err)
	require.True(t, want.EqualVT(got))

	require.NoError(t, named.Flags().Set("type", "transaction:reference"))
	_, err = resolveInspectIndex(named, "ledger")
	require.ErrorContains(t, err, "only supported on metadata indexes")
}
