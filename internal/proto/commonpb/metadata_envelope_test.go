package commonpb

import (
	"testing"

	"github.com/stretchr/testify/require"

	jsonPkg "github.com/formancehq/ledger/v3/internal/adapter/json"
)

func TestMetadataMapExplicitValues(t *testing.T) {
	t.Parallel()
	var metadata MetadataMap
	err := jsonPkg.UnmarshalUseNumber([]byte(`{"date":{"type":"datetime","value":"2020-01-01T00:00:00Z"},"signed":{"type":"int64","value":"42"},"unsigned":{"type":"uint64","value":"18446744073709551615"},"text":{"type":"string","value":"42"},"invalid":{"type":"null","original":"not-a-date"},"omitted":null}`), &metadata)
	require.NoError(t, err)
	require.IsType(t, &MetadataValue_DatetimeValue{}, metadata.GetValues()["date"].GetType())
	require.IsType(t, &MetadataValue_IntValue{}, metadata.GetValues()["signed"].GetType())
	require.Equal(t, ^uint64(0), metadata.GetValues()["unsigned"].GetUintValue())
	require.IsType(t, &MetadataValue_StringValue{}, metadata.GetValues()["text"].GetType())
	require.Equal(t, "not-a-date", metadata.GetValues()["invalid"].GetNullValue().GetOriginal())
	require.NotContains(t, metadata.GetValues(), "omitted")
}

func TestMetadataMapRejectsMalformedExplicitValues(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`{"k":{"type":"uint64","value":"-1"}}`,
		`{"k":{"type":"int64","value":42}}`,
		`{"k":{"type":"datetime","value":"yesterday"}}`,
		`{"k":{"type":"null","value":null}}`,
		`{"k":{"type":"string","value":"x","extra":true}}`,
	} {
		var metadata MetadataMap
		require.Error(t, jsonPkg.UnmarshalUseNumber([]byte(body), &metadata), body)
	}
}
