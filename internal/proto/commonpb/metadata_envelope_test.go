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
	require.IsType(t, &MetadataValue_DatetimeValue{}, metadata.Values["date"].Type)
	require.IsType(t, &MetadataValue_IntValue{}, metadata.Values["signed"].Type)
	require.Equal(t, uint64(^uint64(0)), metadata.Values["unsigned"].GetUintValue())
	require.IsType(t, &MetadataValue_StringValue{}, metadata.Values["text"].Type)
	require.Equal(t, "not-a-date", metadata.Values["invalid"].GetNullValue().GetOriginal())
	require.NotContains(t, metadata.Values, "omitted")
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
