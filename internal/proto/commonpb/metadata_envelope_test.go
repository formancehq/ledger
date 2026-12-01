package commonpb

import (
	"testing"

	"github.com/stretchr/testify/require"

	jsonPkg "github.com/formancehq/ledger/v3/internal/adapter/json"
)

func TestMetadataMapExplicitValues(t *testing.T) {
	t.Parallel()
	var metadata MetadataMap
	err := jsonPkg.UnmarshalUseNumber([]byte(`{"date":{"datetimeValue":"1577836800000000"},"signed":{"intValue":"42"},"unsigned":{"uintValue":"18446744073709551615"},"text":{"stringValue":"42"},"invalid":{"nullValue":{"original":"not-a-date"}},"unset":{},"omitted":null}`), &metadata)
	require.NoError(t, err)
	require.IsType(t, &MetadataValue_DatetimeValue{}, metadata.GetValues()["date"].GetType())
	require.IsType(t, &MetadataValue_IntValue{}, metadata.GetValues()["signed"].GetType())
	require.Equal(t, ^uint64(0), metadata.GetValues()["unsigned"].GetUintValue())
	require.IsType(t, &MetadataValue_StringValue{}, metadata.GetValues()["text"].GetType())
	require.Equal(t, "not-a-date", metadata.GetValues()["invalid"].GetNullValue().GetOriginal())
	require.Contains(t, metadata.GetValues(), "unset")
	require.Nil(t, metadata.GetValues()["unset"].GetType())
	require.NotContains(t, metadata.GetValues(), "omitted")
}

func TestMetadataMapRejectsMalformedExplicitValues(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`{"k":{"uintValue":"-1"}}`,
		`{"k":{"intValue":"not-an-integer"}}`,
		`{"k":{"datetimeValue":"yesterday"}}`,
		`{"k":{"nullValue":null}}`,
		`{"k":{"nullValue":{"original":null}}}`,
		`{"k":{"nullValue":{"extra":true}}}`,
		`{"k":{"stringValue":"x","extra":true}}`,
	} {
		var metadata MetadataMap
		require.Error(t, jsonPkg.UnmarshalUseNumber([]byte(body), &metadata), body)
	}
}
